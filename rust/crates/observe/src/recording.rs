//! An always-compiled in-memory recorder beside the [`Tracer`] port (Pass O §3.2), so tests read back the spans a
//! statement starts without depending on the metrics root's exporter or a testkit crate.

use std::{
    collections::VecDeque,
    future::poll_fn,
    sync::{Arc, Mutex},
    task::{Poll, Waker},
};

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_effects::{Entropy, Monotonic, Tick, WallClock, WallTime};
use rtdb_value::error::{Anomaly, Result};

use crate::{SpanContext, TraceSpan, TraceValue, Tracer};

/// One completed span, with its attributes rendered as text.
pub struct RecordedSpan {
    pub context: SpanContext,
    pub parent: Option<SpanContext>,
    pub name: String,
    pub started: WallTime,
    pub ended: WallTime,
    attributes: Vec<(String, String)>,
    _reservation: Arc<MemoryReservation>,
}

impl RecordedSpan {
    pub fn attributes(&self) -> impl Iterator<Item = (&str, &str)> {
        self.attributes.iter().map(|(name, value)| (name.as_str(), value.as_str()))
    }
}

struct Queue {
    closed: bool,
    spans: VecDeque<RecordedSpan>,
    waker: Option<Waker>,
}

struct Shared {
    queue: Mutex<Queue>,
    capacity: usize,
    memory: Arc<MemoryBudget>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    entropy: Arc<dyn Entropy>,
    _reservation: Arc<MemoryReservation>,
}

/// Records up to `capacity` completed spans, each charged to `memory`; later spans are dropped until the receiver
/// takes some. Closing it ends the receiver once the recorded spans are drained.
pub struct SpanRecorder {
    shared: Arc<Shared>,
    query: bool,
    transaction: bool,
}

/// Yields the spans a [`SpanRecorder`] completed, in completion order.
pub struct SpanReceiver {
    shared: Arc<Shared>,
}

pub fn trace_recording(
    memory: Arc<MemoryBudget>,
    capacity: usize,
    query: bool,
    transaction: bool,
) -> Result<(Arc<SpanRecorder>, SpanReceiver)> {
    trace_recording_with_effects(
        memory,
        capacity,
        query,
        transaction,
        rtdb_effects::system::monotonic(),
        rtdb_effects::system::wall(),
        rtdb_effects::system::entropy(),
    )
}

pub fn trace_recording_with_effects(
    memory: Arc<MemoryBudget>,
    capacity: usize,
    query: bool,
    transaction: bool,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    entropy: Arc<dyn Entropy>,
) -> Result<(Arc<SpanRecorder>, SpanReceiver)> {
    if capacity == 0 {
        return Err(Anomaly::from_code(crate::errors::CAPACITY, "Trace capacity must be positive"));
    }
    let bytes = capacity
        .checked_mul(std::mem::size_of::<RecordedSpan>())
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(|| Anomaly::from_code(crate::errors::SIZE, "Trace allocation size overflow"))?;
    let reservation = memory.reserve(bytes)?;
    let shared = Arc::new(Shared {
        queue: Mutex::new(Queue {
            closed: false,
            spans: VecDeque::with_capacity(capacity),
            waker: None,
        }),
        capacity,
        memory,
        monotonic,
        wall,
        entropy,
        _reservation: reservation,
    });
    Ok((
        Arc::new(SpanRecorder {
            shared: Arc::clone(&shared),
            query,
            transaction,
        }),
        SpanReceiver { shared },
    ))
}

impl SpanRecorder {
    /// Closes admission; the receiver drains the spans already recorded.
    pub fn close(&self) {
        let waker = {
            let mut queue = self.shared.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            queue.closed = true;
            queue.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl Tracer for SpanRecorder {
    fn query_enabled(&self) -> bool { self.query }
    fn transaction_enabled(&self) -> bool { self.transaction }

    fn start(&self, parent: Option<SpanContext>, name: &str, attributes: &[(&str, TraceValue<'_>)]) -> Option<Box<dyn TraceSpan>> {
        if self.shared.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).closed {
            return None;
        }
        let reservation = self.shared.memory.reserve(name.len().checked_add(4096)?).ok()?;
        let trace_id = match parent {
            Some(parent) => parent.trace_id,
            None => {
                let mut id = [0u8; 16];
                self.shared.entropy.fill_bytes(&mut id).ok()?;
                id
            }
        };
        let mut span_id = [0u8; 8];
        self.shared.entropy.fill_bytes(&mut span_id).ok()?;
        let started = self.shared.wall.now();
        let mut span = OpenSpan {
            shared: Arc::clone(&self.shared),
            started_tick: self.shared.monotonic.now(),
            span: Some(RecordedSpan {
                context: SpanContext { trace_id, span_id },
                parent,
                name: name.to_owned(),
                started,
                ended: started,
                attributes: Vec::new(),
                _reservation: reservation,
            }),
        };
        for (name, value) in attributes {
            span.attribute(name, *value);
        }
        Some(Box::new(span))
    }
}

struct OpenSpan {
    shared: Arc<Shared>,
    started_tick: Tick,
    span: Option<RecordedSpan>,
}

impl TraceSpan for OpenSpan {
    fn context(&self) -> SpanContext {
        self.span.as_ref().expect("an open span owns its record").context
    }

    fn attribute(&mut self, name: &str, value: TraceValue<'_>) {
        let span = self.span.as_mut().expect("an open span owns its record");
        let value = match value {
            TraceValue::Text(value) => value.to_owned(),
            TraceValue::Integer(value) => value.to_string(),
            TraceValue::Unsigned(value) => value.min(i64::MAX as u64).to_string(),
            TraceValue::Boolean(value) => value.to_string(),
        };
        match span.attributes.iter_mut().find(|(existing, _)| existing == name) {
            Some((_, existing)) => *existing = value,
            None => span.attributes.push((name.to_owned(), value)),
        }
    }
}

impl Drop for OpenSpan {
    fn drop(&mut self) {
        let Some(mut span) = self.span.take() else { return };
        span.ended = span
            .started
            .saturating_add(self.shared.monotonic.now().saturating_duration_since(self.started_tick));
        let waker = {
            let mut queue = self.shared.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if queue.closed || queue.spans.len() == self.shared.capacity {
                return;
            }
            queue.spans.push_back(span);
            queue.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl SpanReceiver {
    /// The next completed span, or `None` once the recorder is closed and drained.
    pub async fn next(&mut self) -> Option<RecordedSpan> {
        poll_fn(|cx| {
            let mut queue = self.shared.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(span) = queue.spans.pop_front() {
                return Poll::Ready(Some(span));
            }
            if queue.closed {
                return Poll::Ready(None);
            }
            queue.waker = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
}

impl Drop for SpanReceiver {
    fn drop(&mut self) {
        let waker = {
            let mut queue = self.shared.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            queue.closed = true;
            queue.spans.clear();
            queue.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, RawWaker, RawWakerVTable};

    fn noop_waker() -> Waker {
        const VTABLE: RawWakerVTable = RawWakerVTable::new(
            |p| RawWaker::new(p, &VTABLE),
            |_| {},
            |_| {},
            |_| {},
        );
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    fn poll_ready<F: std::future::Future>(future: F) -> F::Output {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        match pin!(future).poll(&mut cx) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("expected span receiver to be ready"),
        }
    }

    #[test]
    fn a_recorded_span_carries_its_parent_name_and_last_attribute_values() {
        let (recorder, mut spans) = trace_recording(MemoryBudget::new(1 << 20), 4, true, false).unwrap();
        let root = recorder.start(None, "rtdb.query", &[]).unwrap();
        let mut child = recorder
            .start(Some(root.context()), "query.cursor.table", &[("rows", TraceValue::Integer(1))])
            .unwrap();
        child.attribute("rows", TraceValue::Unsigned(2));
        child.attribute("done", TraceValue::Boolean(true));
        let parent = root.context();
        drop(child);
        drop(root);
        recorder.close();
        let child = poll_ready(spans.next()).unwrap();
        assert_eq!(child.name, "query.cursor.table");
        assert_eq!(child.parent, Some(parent));
        assert_eq!(child.context.trace_id, parent.trace_id);
        assert_eq!(child.attributes().collect::<Vec<_>>(), [("rows", "2"), ("done", "true")]);
        assert!(child.ended >= child.started);
        assert_eq!(poll_ready(spans.next()).unwrap().name, "rtdb.query");
        assert!(poll_ready(spans.next()).is_none());
    }

    #[test]
    fn a_full_recorder_drops_later_spans_and_a_closed_one_starts_none() {
        let (recorder, mut spans) = trace_recording(MemoryBudget::new(1 << 20), 1, true, false).unwrap();
        drop(recorder.start(None, "first", &[]));
        drop(recorder.start(None, "second", &[]));
        recorder.close();
        assert!(recorder.start(None, "third", &[]).is_none());
        assert_eq!(poll_ready(spans.next()).unwrap().name, "first");
        assert!(poll_ready(spans.next()).is_none());
    }
}

/// An in-memory test sink for assertions on incidents emitted through the observation port.
#[derive(Default)]
pub struct IncidentRecorder(Mutex<Vec<crate::Incident>>);

impl IncidentRecorder {
    pub fn count(&self, kind: &str) -> usize {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter().filter(|incident| incident.kind == kind).count()
    }

    pub fn take(&self) -> Vec<crate::Incident> {
        std::mem::take(&mut *self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()))
    }
}

impl crate::IncidentSink for IncidentRecorder {
    fn record(&self, incident: crate::Incident) {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).push(incident);
    }
}
