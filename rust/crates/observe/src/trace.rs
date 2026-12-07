use serde::Serialize;

/// Correlates one authenticated loglet decision with the catalog selected for its read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CertifiedRead {
    pub invocation: [u8; 16],
    pub stream: String,
    pub epoch: u64,
    pub ensemble: [u8; 32],
    pub through: i64,
    pub decision: [u8; 32],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpanContext { pub trace_id: [u8; 16], pub span_id: [u8; 8] }

#[derive(Clone, Copy, Debug)]
pub enum TraceValue<'a> { Text(&'a str), Integer(i64), Unsigned(u64), Boolean(bool) }

/// An owned span ends once when dropped; attributes are copied before each call returns.
pub trait TraceSpan: Send {
    fn context(&self) -> SpanContext;
    fn attribute(&mut self, name: &str, value: TraceValue<'_>);
}

/// Starts spans synchronously without waiting for export; allocation admission may decline a span.
/// Completed spans may be dropped when the export queue is full.
/// Implementations must not panic or retain borrowed attribute data.
pub trait Tracer: Send + Sync {
    fn query_enabled(&self) -> bool;
    fn transaction_enabled(&self) -> bool;
    fn start(&self, parent: Option<SpanContext>, name: &str, attributes: &[(&str, TraceValue<'_>)]) -> Option<Box<dyn TraceSpan>>;
}
