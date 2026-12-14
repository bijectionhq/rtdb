pub use crate::metrics::{
    OTLP_PROTOBUF_CONTENT_TYPE, OtlpExportTracePartialSuccess, OtlpExportTraceRequest,
    OtlpExportTraceResponse, OtlpValue, TraceRecorder, decode_trace_request,
    encode_trace_response,
};
use std::sync::Arc;
use std::time::Duration;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::{Entropy, Monotonic, WallClock};
use crate::metrics::{TraceReceiver, TraceRecord, TraceRecorder};
use rtdb_outbound::binding::{MAX_EXPORT_RESPONSE, Otlp};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;

/// The most spans one OTLP request carries.
const MAX_BATCH_SPANS: usize = 64;
/// How long a batch waits for more spans after its first.
const BATCH_WINDOW: Duration = Duration::from_millis(250);

#[derive(Clone)]
pub struct TraceExportHandle { recorder: Arc<TraceRecorder>, drain: CancellationToken }
impl TraceExportHandle {
    pub fn recorder(&self) -> &Arc<TraceRecorder> { &self.recorder }
    /// Stops accepting spans and gives already admitted exports a bounded drain period.
    pub fn close(&self) { self.recorder.close(); self.drain.cancel(); }
}
pub struct TraceExporter {
    monotonic: Arc<dyn Monotonic>,
    handle: TraceExportHandle, receiver: TraceReceiver, export: Otlp,
    service: String, memory: Arc<MemoryBudget>, _reservation: Arc<MemoryReservation>,
}
impl TraceExporter {
    /// Construction starts no work; the owner starts `run`, then closes admission before joining it.
    pub fn open(
        settings: &crate::config::TracingSettings,
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        entropy: Arc<dyn Entropy>,
        export: Otlp,
    ) -> Result<(TraceExportHandle, Self)> {
        let batch = MAX_BATCH_SPANS * std::mem::size_of::<TraceRecord>();
        let reservation = memory.reserve(settings.endpoint.len().checked_add(settings.service_name.len()).and_then(|bytes| bytes.checked_mul(8)).and_then(|bytes| bytes.checked_add(65_536 + batch)).ok_or_else(size_error)?)?;
        let (recorder, receiver) = TraceRecorder::new(Arc::clone(&memory), 1024, settings.query_tracing, settings.transaction_tracing, Arc::clone(&monotonic), wall, entropy)?;
        let handle = TraceExportHandle { recorder, drain: CancellationToken::new() };
        Ok((handle.clone(), Self { handle, receiver, export, monotonic, service: settings.service_name.clone(), memory, _reservation: reservation }))
    }
    pub async fn run(mut self) {
        let drain = self.handle.drain.clone();
        let monotonic = Arc::clone(&self.monotonic);
        let work = self.export_all(); tokio::pin!(work);
        tokio::select! {
            _ = &mut work => (),
            _ = drain.cancelled() => {
                let deadline = monotonic.now().saturating_add(Duration::from_secs(30));
                tokio::select! {
                    biased;
                    _ = &mut work => (),
                    _ = monotonic.sleep_until(deadline) => ::tracing::warn!("Trace export drain timed out"),
                }
            }
        }
    }
    /// Waits for a span, gathers up to [`MAX_BATCH_SPANS`] within [`BATCH_WINDOW`] of it, and sends them as one request.
    async fn export_all(&mut self) {
        let mut batch = Vec::with_capacity(MAX_BATCH_SPANS);
        while let Some(first) = self.receiver.next().await {
            batch.push(first);
            let deadline = self.monotonic.now().saturating_add(BATCH_WINDOW);
            while batch.len() < MAX_BATCH_SPANS {
                if let Some(record) = self.receiver.try_next() { batch.push(record); continue; }
                tokio::select! {
                    biased;
                    record = self.receiver.next() => match record { Some(record) => batch.push(record), None => break },
                    _ = self.monotonic.sleep_until(deadline) => break,
                }
            }
            let count = batch.len() as u64;
            match self.export(&batch).await {
                Ok(rejected) => {
                    let rejected = rejected.min(count);
                    self.receiver.exported_batch(count - rejected);
                    self.receiver.failed_batch(rejected);
                }
                Err(error) => { self.receiver.failed_batch(count); ::tracing::warn!("Trace export of {count} span(s) failed: {error}"); }
            }
            batch.clear();
        }
    }
    /// Sends `records` as one OTLP request and returns how many of them the endpoint rejected.
    async fn export(&self, records: &[TraceRecord]) -> Result<u64> {
        let payload = TraceRecord::encode_batch(records, &self.service, &self.memory)?.into_bytes();
        let deadline = self.monotonic.now().saturating_add(Duration::from_secs(10));
        let work = async {
            for attempt in 0..5 {
                let response = self.export.post(payload.clone()).await;
                let mut delay = Duration::from_millis(1000u64 << attempt);
                match response {
                    Ok(response) => {
                        let status = response.status();
                        if status.is_success() {
                            let _reservation = self.memory.reserve(MAX_EXPORT_RESPONSE.get() * 32)?;
                            let body = response.bytes().await.map_err(|_| unavailable())?;
                            if body.is_empty() { return Ok(0); }
                            let response = crate::metrics::decode_trace_response(&body).map_err(|_| invalid("OTLP endpoint returned invalid protobuf"))?;
                            let Some(partial) = response.partial_success else { return Ok(0) };
                            let rejected = u64::try_from(partial.rejected_spans).unwrap_or(0);
                            if rejected > 0 { ::tracing::warn!("OTLP rejected {rejected} span(s): {}", partial.error_message); }
                            else if !partial.error_message.is_empty() { ::tracing::warn!("OTLP export warning: {}", partial.error_message); }
                            return Ok(rejected);
                        }
                        if ![429, 502, 503, 504].contains(&status.as_u16()) { return Err(invalid(format!("OTLP endpoint returned HTTP {}", status.as_u16()))); }
                        if let Some(seconds) = response.headers().get("retry-after").and_then(|value| value.to_str().ok()).and_then(|value| value.parse::<u64>().ok()) { delay = Duration::from_secs(seconds); }
                    }
                    Err(_) => (),
                }
                if attempt == 4 { return Err(unavailable()); }
                self.monotonic.sleep(delay).await;
            }
            Err(unavailable())
        };
        tokio::select! {
            biased;
            res = work => res,
            _ = self.monotonic.sleep_until(deadline) => Err(unavailable()),
        }
    }
}
impl Drop for TraceExporter { fn drop(&mut self) { self.handle.close(); } }
fn invalid(message: impl Into<String>) -> Anomaly { Anomaly::from_code(crate::errors::TRACING_EXPORT, message) }
fn unavailable() -> Anomaly { Anomaly::from_code(crate::errors::UNAVAILABLE, "OTLP endpoint was unavailable before the export deadline") }
fn size_error() -> Anomaly { invalid("Trace exporter allocation size overflow") }
