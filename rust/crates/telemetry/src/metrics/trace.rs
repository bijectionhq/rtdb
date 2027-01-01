use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use parking_lot::Mutex;
use prost::Message;
use bijection_effects::{Entropy, Monotonic, Tick, WallClock, WallTime};
use rtdb_observe::{SpanContext, TraceSpan, TraceValue, Tracer};
use {rtdb_value::error::{Anomaly, Result}, rtdb_budget::memory::{MemoryBudget, MemoryReservation}};
use tokio::sync::Notify;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod trace_step;

/// Content-Type for OTLP/HTTP protobuf trace requests and responses, matching upstream `OtlpHttpSpanExporter`.
pub const OTLP_PROTOBUF_CONTENT_TYPE: &str = "application/x-protobuf";

/// `opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpExportTraceRequest {
    #[prost(message, repeated, tag = "1")]
    pub resource_spans: Vec<OtlpResourceSpans>,
}

/// `opentelemetry.proto.trace.v1.ResourceSpans`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpResourceSpans {
    #[prost(message, optional, tag = "1")]
    pub resource: Option<OtlpResource>,
    #[prost(message, repeated, tag = "2")]
    pub scope_spans: Vec<OtlpScopeSpans>,
}

/// `opentelemetry.proto.resource.v1.Resource`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpResource {
    #[prost(message, repeated, tag = "1")]
    pub attributes: Vec<OtlpKeyValue>,
}

/// `opentelemetry.proto.trace.v1.ScopeSpans`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpScopeSpans {
    #[prost(message, optional, tag = "1")]
    pub scope: Option<OtlpInstrumentationScope>,
    #[prost(message, repeated, tag = "2")]
    pub spans: Vec<OtlpSpan>,
}

/// `opentelemetry.proto.common.v1.InstrumentationScope`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpInstrumentationScope {
    #[prost(string, tag = "1")]
    pub name: String,
}

/// `opentelemetry.proto.trace.v1.Span`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpSpan {
    #[prost(bytes = "vec", tag = "1")]
    pub trace_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub span_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "4")]
    pub parent_span_id: Vec<u8>,
    #[prost(string, tag = "5")]
    pub name: String,
    #[prost(int32, tag = "6")]
    pub kind: i32,
    #[prost(fixed64, tag = "7")]
    pub start_time_unix_nano: u64,
    #[prost(fixed64, tag = "8")]
    pub end_time_unix_nano: u64,
    #[prost(message, repeated, tag = "9")]
    pub attributes: Vec<OtlpKeyValue>,
    #[prost(uint32, tag = "10")]
    pub dropped_attributes_count: u32,
    #[prost(fixed32, tag = "16")]
    pub flags: u32,
}

/// `opentelemetry.proto.common.v1.KeyValue`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpKeyValue {
    #[prost(string, tag = "1")]
    pub key: String,
    #[prost(message, optional, tag = "2")]
    pub value: Option<OtlpAnyValue>,
}

/// `opentelemetry.proto.common.v1.AnyValue`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpAnyValue {
    #[prost(oneof = "OtlpValue", tags = "1, 2, 3")]
    pub value: Option<OtlpValue>,
}

/// Supported scalar legs of `opentelemetry.proto.common.v1.AnyValue`.
#[derive(Clone, PartialEq, prost::Oneof)]
pub enum OtlpValue {
    #[prost(string, tag = "1")]
    StringValue(String),
    #[prost(bool, tag = "2")]
    BoolValue(bool),
    #[prost(int64, tag = "3")]
    IntValue(i64),
}

/// `opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpExportTraceResponse {
    #[prost(message, optional, tag = "1")]
    pub partial_success: Option<OtlpExportTracePartialSuccess>,
}

/// `opentelemetry.proto.collector.trace.v1.ExportTracePartialSuccess`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct OtlpExportTracePartialSuccess {
    #[prost(int64, tag = "1")]
    pub rejected_spans: i64,
    #[prost(string, tag = "2")]
    pub error_message: String,
}

/// Decodes an OTLP/HTTP protobuf `ExportTraceServiceRequest`.
#[cfg(any(test, feature = "test-support"))]
pub fn decode_trace_request(bytes: &[u8]) -> Result<OtlpExportTraceRequest> {
    OtlpExportTraceRequest::decode(bytes).map_err(|error| Anomaly::from_code(crate::metrics::errors::DECODE, error.to_string()))
}

/// Decodes an OTLP/HTTP protobuf `ExportTraceServiceResponse`.
pub(crate) fn decode_trace_response(bytes: &[u8]) -> Result<OtlpExportTraceResponse> {
    OtlpExportTraceResponse::decode(bytes).map_err(|error| Anomaly::from_code(crate::metrics::errors::DECODE, error.to_string()))
}

/// Encodes an OTLP/HTTP protobuf `ExportTraceServiceResponse`.
#[cfg(any(test, feature = "test-support"))]
pub fn encode_trace_response(response: &OtlpExportTraceResponse) -> Vec<u8> {
    response.encode_to_vec()
}

pub(crate) fn string_attribute(key: &str, value: &str) -> OtlpKeyValue {
    OtlpKeyValue { key: key.into(), value: Some(OtlpAnyValue { value: Some(OtlpValue::StringValue(value.into())) }) }
}

const ATTRIBUTES: usize = 128;
struct Attribute { name: String, value: AttributeValue, _reservation: Arc<MemoryReservation> }

enum AttributeValue { Text(String), Integer(i64, String), Boolean(bool) }

impl AttributeValue {
    fn of(value: TraceValue<'_>) -> Self {
        match value {
            TraceValue::Text(value) => Self::Text(value.to_owned()),
            TraceValue::Integer(value) => Self::Integer(value, value.to_string()),
            TraceValue::Unsigned(value) => {
                let signed = trace_step::signed(value);
                Self::Integer(signed, signed.to_string())
            }
            TraceValue::Boolean(value) => Self::Boolean(value),
        }
    }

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
    fn store_attribute(&mut self, attribute: Option<Attribute>) {
        self.dropped_attributes = trace_step::after_attribute(self.dropped_attributes, attribute.is_some());
        if let Some(attribute) = attribute {
            match self.attributes.iter_mut().find(|held| held.name == attribute.name) {
                Some(held) => *held = attribute,
                None => self.attributes.push(attribute),
            }
        }
    }

    pub(crate) fn attributes(&self) -> impl Iterator<Item = (&str, &str)> { self.attributes.iter().map(|attribute| (attribute.name.as_str(), attribute.value.text())) }
    /// Encodes `records` as one OTLP/HTTP protobuf `ExportTraceServiceRequest` whose one scope carries every span, in order.
    /// The reservation bounds the request messages and their encoding while both live, then shrinks to the encoded bytes
    /// the payload retains.
    pub(crate) fn encode_batch(records: &[TraceRecord], service: &str, memory: &Arc<MemoryBudget>) -> Result<crate::otlp::Payload> {
        let resource = [
            ("service.name", service),
            ("telemetry.sdk.language", "rust"),
            ("telemetry.sdk.name", "rtdb"),
            ("telemetry.sdk.version", env!("CARGO_PKG_VERSION")),
        ];
        let envelope = std::mem::size_of::<OtlpExportTraceRequest>() + std::mem::size_of::<OtlpResourceSpans>() + std::mem::size_of::<OtlpResource>()
            + std::mem::size_of::<OtlpScopeSpans>() + std::mem::size_of::<OtlpInstrumentationScope>() + 5 * MESSAGE_FRAMING + SCOPE.len();
        let bytes = resource.iter().try_fold(envelope, |bytes, (key, value)| size(bytes, attribute_bytes(key.len(), value.len())?))?;
        let bytes = records.iter().try_fold(bytes, |bytes, record| size(bytes, record.span_bytes()?))?;
        // The messages and their encoding are each at most `bytes`, and live together until the messages drop.
        let reservation = memory.reserve(trace_step::payload_charge(bytes).ok_or_else(overflow)?)?;
        let request = OtlpExportTraceRequest {
            resource_spans: vec![OtlpResourceSpans {
                resource: Some(OtlpResource {
                    attributes: resource.iter().map(|(key, value)| string_attribute(key, value)).collect(),
                }),
                scope_spans: vec![OtlpScopeSpans {
                    scope: Some(OtlpInstrumentationScope { name: SCOPE.into() }),
                    spans: records.iter().map(TraceRecord::otlp).collect(),
                }],
            }],
        };
        crate::otlp::Payload::encode(request, reservation)
    }
    /// An upper bound on this span's message and on its encoding.
    fn span_bytes(&self) -> Result<usize> {
        let message = std::mem::size_of::<OtlpSpan>() + MESSAGE_FRAMING;
        let span = trace_step::span_base(message, self.context.trace_id.len(), self.context.span_id.len()).ok_or_else(overflow)?;
        self.attributes.iter().try_fold(size(span, self.name.len())?, |bytes, attribute| {
            size(bytes, attribute_bytes(attribute.name.len(), attribute.value.text().len())?)
        })
    }
    fn otlp(&self) -> OtlpSpan {
        OtlpSpan {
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
        }
    }
}
/// The instrumentation scope every exported span belongs to.
const SCOPE: &str = "rtdb";
/// Bytes allowed for one message's protobuf tags and length prefixes.
const MESSAGE_FRAMING: usize = 64;
/// An upper bound on one key/value attribute's message and on its encoding; an integer's decimal text is at least as
/// long as its varint, and a boolean's text at least as long as its one byte.
fn attribute_bytes(key: usize, value: usize) -> Result<usize> {
    size(size(std::mem::size_of::<OtlpKeyValue>() + std::mem::size_of::<OtlpAnyValue>() + 2 * MESSAGE_FRAMING, key)?, value)
}
struct Queue { closed: bool, records: VecDeque<TraceRecord> }
struct Shared {
    queue: Mutex<Queue>, ready: Notify, capacity: usize, memory: Arc<MemoryBudget>,
    monotonic: Arc<dyn Monotonic>, wall: Arc<dyn WallClock>, entropy: Arc<dyn Entropy>,
    dropped: AtomicU64, exported: AtomicU64, failed: AtomicU64, _reservation: Arc<MemoryReservation>,
}
impl Shared {
    /// The budget and the identity of a new span, in the trace of `parent` or in one of its own. `None` where the budget or the
    /// source of randomness refuses.
    fn admit_span(&self, bytes: usize, parent: Option<SpanContext>) -> Option<(Arc<MemoryReservation>, SpanContext)> {
        let reservation = self.memory.reserve(bytes).ok()?;
        let trace_id = match parent { Some(parent) => parent.trace_id, None => self.random()? };
        Some((reservation, SpanContext { trace_id, span_id: self.random()? }))
    }
    fn random<const N: usize>(&self) -> Option<[u8; N]> {
        let mut id = [0u8; N];
        self.entropy.fill_bytes(&mut id).ok()?;
        Some(id)
    }
}
pub struct TraceRecorder { shared: Arc<Shared>, query: bool, transaction: bool }
pub(crate) struct TraceReceiver { shared: Arc<Shared> }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceStats { pub dropped: u64, pub exported: u64, pub failed: u64 }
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
        let reservation = memory.reserve(trace_step::queue_charge(capacity, std::mem::size_of::<TraceRecord>()).ok_or_else(overflow)?)?;
        let shared = Arc::new(Shared {
            queue: Mutex::new(Queue { closed: false, records: VecDeque::with_capacity(capacity) }),
            ready: Notify::new(), capacity, memory, monotonic, wall, entropy,
            dropped: AtomicU64::new(0), exported: AtomicU64::new(0), failed: AtomicU64::new(0), _reservation: reservation,
        });
        Ok((Arc::new(Self { shared: Arc::clone(&shared), query, transaction }), TraceReceiver { shared }))
    }
    /// Closes admission to the queue; its receiver drains records already admitted.
    pub(crate) fn close(&self) { self.shared.queue.lock().closed = true; self.shared.ready.notify_waiters(); }
    pub fn stats(&self) -> TraceStats { TraceStats { dropped: self.shared.dropped.load(Ordering::Relaxed), exported: self.shared.exported.load(Ordering::Relaxed), failed: self.shared.failed.load(Ordering::Relaxed) } }
}
impl Tracer for TraceRecorder {
    fn query_enabled(&self) -> bool { self.query }
    fn transaction_enabled(&self) -> bool { self.transaction }
    fn start(&self, parent: Option<SpanContext>, name: &str, attributes: &[(&str, TraceValue<'_>)]) -> Option<Box<dyn TraceSpan>> {
        if self.shared.queue.lock().closed { return None; }
        let bytes = trace_step::span_charge(name.len(), ATTRIBUTES, std::mem::size_of::<Attribute>())?;
        let Some((reservation, context)) = self.shared.admit_span(bytes, parent) else {
            self.shared.dropped.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        let started = self.shared.wall.now();
        let started_tick = self.shared.monotonic.now();
        let mut span = RecordedSpan {
            shared: Arc::clone(&self.shared),
            started_tick,
            record: TraceRecord { context, parent, name: name.into(), started, ended: started, attributes: Vec::with_capacity(ATTRIBUTES), dropped_attributes: 0, _reservation: reservation },
        };
        for (name, value) in attributes { span.attribute(name, *value); }
        Some(Box::new(span))
    }
}
struct RecordedSpan { shared: Arc<Shared>, started_tick: Tick, record: TraceRecord }
impl RecordedSpan {
    /// The attribute with the budget that it holds, or `None` where the budget refuses it.
    fn funded(&self, name: &str, value: TraceValue<'_>) -> Option<Attribute> {
        let text = match value { TraceValue::Text(text) => Some(text.len()), _ => None };
        let bytes = trace_step::attribute_charge(name.len(), trace_step::value_length(text))?;
        let reservation = self.shared.memory.reserve(bytes).ok()?;
        Some(Attribute { name: name.into(), value: AttributeValue::of(value), _reservation: reservation })
    }
}
impl TraceSpan for RecordedSpan {
    fn context(&self) -> SpanContext { self.record.context }
    fn attribute(&mut self, name: &str, value: TraceValue<'_>) {
        let known = self.record.attributes.iter().any(|attribute| attribute.name == name);
        let refused = trace_step::refuses_attribute(known, self.record.attributes.len(), ATTRIBUTES);
        let attribute = (!refused).then(|| self.funded(name, value)).flatten();
        self.record.store_attribute(attribute);
    }
}
impl Drop for RecordedSpan {
    fn drop(&mut self) {
        let elapsed = self.shared.monotonic.now().saturating_duration_since(self.started_tick);
        let TraceRecord { context, parent, name, started, ended: _, attributes, dropped_attributes, _reservation } = &mut self.record;
        let record = TraceRecord {
            context: *context, parent: *parent, name: std::mem::take(name), started: *started, ended: started.saturating_add(elapsed),
            attributes: std::mem::take(attributes), dropped_attributes: *dropped_attributes, _reservation: Arc::clone(_reservation),
        };
        let mut queue = self.shared.queue.lock();
        if !trace_step::admits(queue.closed, queue.records.len(), self.shared.capacity) { self.shared.dropped.fetch_add(1, Ordering::Relaxed); return; }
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
    /// The next queued record, without waiting for one.
    pub(crate) fn try_next(&mut self) -> Option<TraceRecord> { self.shared.queue.lock().records.pop_front() }
    /// Counts `count` spans the endpoint accepted.
    pub(crate) fn exported_batch(&self, count: u64) { self.shared.exported.fetch_add(count, Ordering::Relaxed); }
    /// Counts `count` spans that failed to encode, send, or be accepted.
    pub(crate) fn failed_batch(&self, count: u64) { self.shared.failed.fetch_add(count, Ordering::Relaxed); }
}
impl Drop for TraceReceiver {
    fn drop(&mut self) { let mut queue = self.shared.queue.lock(); queue.closed = true; self.shared.dropped.fetch_add(queue.records.len() as u64, Ordering::Relaxed); queue.records.clear(); drop(queue); self.shared.ready.notify_waiters(); }
}
impl crate::metrics::Registry {
    /// Publishes `recorder`'s dropped, exported and failed span totals for as long as the registration is kept.
    pub fn register_trace_stats(&self, recorder: Arc<TraceRecorder>) -> Result<rtdb_observe::registry::MetricRegistration> {
        let series = ["rtdb.trace.dropped", "rtdb.trace.exported", "rtdb.trace.failed"].into_iter()
            .map(|name| rtdb_observe::registry::ObservedSeries { name, tags: BTreeMap::new() })
            .collect();
        let totals = move || { let stats = recorder.stats(); vec![stats.dropped, stats.exported, stats.failed] };
        self.register_observed_counters(series, Arc::new(totals), rtdb_observe::registry::MetricScope::Process)
    }
}
pub(crate) fn nanos(time: WallTime) -> u64 {
    trace_step::unix_nanos(time.as_micros())
}
fn size(left: usize, right: usize) -> Result<usize> { rtdb_storage_encoding::byte_sum::ByteSum::of(left).plus(right).bytes_or(overflow) }
fn overflow() -> Anomaly { Anomaly::from_code(crate::metrics::errors::SIZE, "Trace allocation size overflow") }

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_observe::{CatalogMetric, CatalogMetrics, TraceValue, Tracer};

    use super::*;

    #[test]
    fn bounded_queue_preserves_parentage_attributes_and_payload_lease_after_receiver_drop() {
        let det = DeterministicEffects::new(Seed(11), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(4 * 1024 * 1024);
            let (recorder, mut receiver) = TraceRecorder::new(
                Arc::clone(&memory), 2, true, false,
                Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), Arc::clone(effects.entropy()),
            ).unwrap();
            assert!(recorder.query_enabled()); assert!(!recorder.transaction_enabled());
            let mut parent = recorder.start(None, "rtdb.query", &[("query.text", TraceValue::Text("SELECT 1"))]).unwrap();
            let parent_context = parent.context();
            let child = recorder.start(Some(parent_context), "query.cursor.output", &[("cursor.page_count", TraceValue::Unsigned(1))]).unwrap();
            effects.monotonic().sleep(Duration::from_millis(5)).await;
            drop(child);
            parent.attribute("query.peak_memory_bytes", TraceValue::Unsigned(120));
            parent.attribute("signed", TraceValue::Integer(-4));
            parent.attribute("spill", TraceValue::Boolean(true));
            drop(parent);
            drop(recorder.start(None, "overflow", &[]).unwrap());
            assert_eq!(recorder.stats().dropped, 1);
            recorder.close();
            let child = receiver.next().await.unwrap(); let parent = receiver.next().await.unwrap();
            assert_eq!(child.parent, Some(parent.context));
            assert_eq!(child.context.trace_id, parent.context.trace_id);
            assert_ne!(child.context.span_id, parent.context.span_id);
            assert_eq!(child.ended.duration_since(child.started), Some(Duration::from_millis(5)));
            let child_payload = TraceRecord::encode_batch(std::slice::from_ref(&child), "native-test", &memory).unwrap().into_bytes();
            let child_request = decode_trace_request(&child_payload).unwrap();
            let encoded_child = &child_request.resource_spans[0].scope_spans[0].spans[0];
            assert_eq!(encoded_child.trace_id, child.context.trace_id.as_slice());
            assert_eq!(encoded_child.span_id, child.context.span_id.as_slice());
            assert_eq!(encoded_child.parent_span_id, parent.context.span_id.as_slice());
            drop(child_payload);
            let payload = TraceRecord::encode_batch(std::slice::from_ref(&parent), "native-test", &memory).unwrap().into_bytes();
            let request = decode_trace_request(&payload).unwrap();
            let resource_attrs = &request.resource_spans[0].resource.as_ref().unwrap().attributes;
            assert_eq!(resource_attrs[0].key, "service.name");
            assert_eq!(resource_attrs[0].value.as_ref().unwrap().value, Some(OtlpValue::StringValue("native-test".into())));
            assert_eq!(request.resource_spans[0].scope_spans[0].scope.as_ref().unwrap().name, "rtdb");
            let encoded = &request.resource_spans[0].scope_spans[0].spans[0];
            assert_eq!(encoded.name, "rtdb.query");
            assert_eq!(encoded.trace_id.len(), 16);
            assert_eq!(encoded.span_id.len(), 8);
            assert!(encoded.parent_span_id.is_empty());
            assert_eq!(encoded.kind, 1);
            assert_eq!(encoded.flags, 1);
            assert_eq!(encoded.attributes[0].value.as_ref().unwrap().value, Some(OtlpValue::StringValue("SELECT 1".into())));
            assert_eq!(encoded.attributes[1].value.as_ref().unwrap().value, Some(OtlpValue::IntValue(120)));
            assert_eq!(encoded.attributes[2].value.as_ref().unwrap().value, Some(OtlpValue::IntValue(-4)));
            assert_eq!(encoded.attributes[3].value.as_ref().unwrap().value, Some(OtlpValue::BoolValue(true)));
            assert!(receiver.next().await.is_none());
            drop(child); drop(parent); drop(receiver); drop(recorder);
            assert!(memory.used_bytes() > 0);
            drop(payload); assert_eq!(memory.used_bytes(), 0);
        });
    }

    #[test]
    fn close_wakes_waiter_and_late_active_span_is_dropped_without_reopening_queue() {
        let det = DeterministicEffects::new(Seed(12), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(1_000_000);
            let (recorder, mut receiver) = TraceRecorder::new(
                Arc::clone(&memory), 1, true, true,
                Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), Arc::clone(effects.entropy()),
            ).unwrap();
            let late = recorder.start(None, "late", &[]).unwrap();
            let waiting = tokio::spawn(async move { assert!(receiver.next().await.is_none()); });
            recorder.close(); waiting.await.unwrap(); drop(late);
            assert_eq!(recorder.stats().dropped, 1);
            assert!(recorder.start(None, "closed", &[]).is_none());
            drop(recorder); assert_eq!(memory.used_bytes(), 0);
        });
    }

    #[test]
    fn span_attribute_limit_counts_drops_and_replacement_keeps_last_value() {
        let det = DeterministicEffects::new(Seed(13), FaultPlan::empty()).unwrap();
        let effects = det.effects();
        det.block_on(async move {
            let memory = MemoryBudget::new(4 * 1024 * 1024);
            let (recorder, mut receiver) = TraceRecorder::new(
                Arc::clone(&memory), 1, true, true,
                Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), Arc::clone(effects.entropy()),
            ).unwrap();
            let mut span = recorder.start(None, "attributes", &[]).unwrap();
            for index in 0..130 { span.attribute(&format!("a{index}"), TraceValue::Unsigned(index)); }
            span.attribute("a0", TraceValue::Text("replacement")); drop(span); recorder.close();
            let record = receiver.next().await.unwrap();
            assert_eq!(record.attributes().count(), 128);
            assert_eq!(record.attributes().next(), Some(("a0", "replacement")));
            let payload = TraceRecord::encode_batch(std::slice::from_ref(&record), "test", &memory).unwrap();
            let request = decode_trace_request(payload.as_ref()).unwrap();
            assert_eq!(request.resource_spans[0].scope_spans[0].spans[0].dropped_attributes_count, 2);
        });
    }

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
        receiver.exported_batch(1);
        receiver.failed_batch(1);
        let rows = registry.metrics().unwrap();
        let count = |expected: &str| rows.rows().iter().find_map(|row| match row {
            CatalogMetric::Counter { name, count, .. } if name == expected => Some(*count),
            _ => None,
        });
        assert_eq!((count("rtdb.trace.dropped"), count("rtdb.trace.exported"), count("rtdb.trace.failed")), (Some(1.0), Some(1.0), Some(1.0)));
    }

    fn recorded(det: &DeterministicEffects, memory: &Arc<MemoryBudget>, capacity: usize) -> (Arc<TraceRecorder>, TraceReceiver) {
        let effects = det.effects();
        TraceRecorder::new(
            Arc::clone(memory), capacity, true, true,
            Arc::clone(effects.monotonic()), Arc::clone(effects.wall()), Arc::clone(effects.entropy()),
        ).unwrap()
    }

    #[test]
    fn a_batch_encodes_every_span_under_one_resource_and_scope_in_order() {
        let det = DeterministicEffects::new(Seed(14), FaultPlan::empty()).unwrap();
        let memory = MemoryBudget::new(4 * 1024 * 1024);
        det.block_on({
            let memory = Arc::clone(&memory);
            let (recorder, mut receiver) = recorded(&det, &memory, 8);
            async move {
                let root = recorder.start(None, "rtdb.query", &[("query.text", TraceValue::Text("SELECT 1"))]).unwrap();
                let root_context = root.context();
                drop(recorder.start(Some(root_context), "query.cursor.table", &[("cursor.page_count", TraceValue::Unsigned(2))]));
                drop(recorder.start(Some(root_context), "query.cursor.output", &[("cursor.done", TraceValue::Boolean(true))]));
                drop(root);
                let mut records = Vec::new();
                while let Some(record) = receiver.try_next() { records.push(record); }
                assert_eq!(records.len(), 3);
                assert!(receiver.try_next().is_none());
                let payload = TraceRecord::encode_batch(&records, "batch-test", &memory).unwrap();
                let request = decode_trace_request(payload.as_ref()).unwrap();
                assert_eq!(request.resource_spans.len(), 1);
                let resource = &request.resource_spans[0];
                assert_eq!(resource.resource.as_ref().unwrap().attributes[0].value.as_ref().unwrap().value, Some(OtlpValue::StringValue("batch-test".into())));
                assert_eq!(resource.scope_spans.len(), 1);
                assert_eq!(resource.scope_spans[0].scope.as_ref().unwrap().name, "rtdb");
                let spans = &resource.scope_spans[0].spans;
                assert_eq!(spans.iter().map(|span| span.name.as_str()).collect::<Vec<_>>(), ["query.cursor.table", "query.cursor.output", "rtdb.query"]);
                for (span, record) in spans.iter().zip(&records) {
                    assert_eq!(span.trace_id, root_context.trace_id.as_slice());
                    assert_eq!(span.span_id, record.context.span_id.as_slice());
                    assert_eq!(span.parent_span_id, record.parent.map_or_else(Vec::new, |parent| parent.span_id.to_vec()));
                }
                assert_eq!(spans[0].attributes[0].value.as_ref().unwrap().value, Some(OtlpValue::IntValue(2)));
                assert_eq!(spans[1].attributes[0].value.as_ref().unwrap().value, Some(OtlpValue::BoolValue(true)));
                assert_eq!(spans[2].attributes[0].value.as_ref().unwrap().value, Some(OtlpValue::StringValue("SELECT 1".into())));
            }
        });
    }

    #[test]
    fn a_batch_payload_retains_exactly_its_encoded_bytes_and_a_refused_batch_retains_nothing() {
        let det = DeterministicEffects::new(Seed(15), FaultPlan::empty()).unwrap();
        let memory = MemoryBudget::new(4 * 1024 * 1024);
        det.block_on({
            let memory = Arc::clone(&memory);
            let (recorder, mut receiver) = recorded(&det, &memory, 64);
            async move {
                for index in 0..64u64 { drop(recorder.start(None, "span", &[("index", TraceValue::Unsigned(index))])); }
                let mut records = Vec::new();
                while let Some(record) = receiver.try_next() { records.push(record); }
                assert_eq!(records.len(), 64);
                let before = memory.used_bytes();
                let payload = TraceRecord::encode_batch(&records, "batch-test", &memory).unwrap();
                assert_eq!(memory.used_bytes() - before, payload.bytes.capacity());
                assert_eq!(decode_trace_request(payload.as_ref()).unwrap().resource_spans[0].scope_spans[0].spans.len(), 64);
                drop(payload);
                assert_eq!(memory.used_bytes(), before);
                let _ballast = memory.reserve(memory.available_bytes() - 1024).unwrap();
                let held = memory.used_bytes();
                assert!(TraceRecord::encode_batch(&records, "batch-test", &memory).is_err());
                assert_eq!(memory.used_bytes(), held);
            }
        });
    }
}
