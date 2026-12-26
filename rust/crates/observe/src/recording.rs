//! An always-compiled in-memory recorder beside the [`Tracer`] port (Pass O §3.2), so tests read back the spans a
//! statement starts without depending on the metrics root's exporter or a testkit crate.
//!
//! It is pure `std`: span and trace identifiers come from a per-recorder sequence, spans carry no timestamps, and the
//! recorder is bounded by its span capacity, so `rtdb-observe` keeps no clock and no edge to `rtdb-effects` or
//! `rtdb-budget`.

use std::{
    collections::VecDeque,
    future::poll_fn,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    task::{Poll, Waker},
};

use rtdb_value::error::{Anomaly, Result};

use crate::{SpanContext, TraceSpan, TraceValue, Tracer};

/// One completed span, with its attributes rendered as text.
pub struct RecordedSpan {
    pub context: SpanContext,
    pub parent: Option<SpanContext>,
    pub name: String,
    attributes: Vec<(String, String)>,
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
    /// The last identifier handed out; every span and root trace takes the next one, so none is zero.
    sequence: AtomicU64,
}

impl Shared {
    fn next_id(&self) -> u64 {
        let mut previous = self.sequence.load(Ordering::Relaxed);
        loop {
            let next = crate::observe_step::next_nonzero_sequence(previous);
            match self.sequence.compare_exchange_weak(previous, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => return next,
                Err(current) => previous = current,
            }
        }
    }
}

/// Records up to `capacity` completed spans; later spans are dropped until the receiver takes some.
/// Closing it ends the receiver once the recorded spans are drained.
pub struct SpanRecorder {
    shared: Arc<Shared>,
    query: bool,
    transaction: bool,
}

/// Yields the spans a [`SpanRecorder`] completed, in completion order.
pub struct SpanReceiver {
    shared: Arc<Shared>,
}

pub fn trace_recording(capacity: usize, query: bool, transaction: bool) -> Result<(Arc<SpanRecorder>, SpanReceiver)> {
    if !crate::observe_step::trace_capacity_valid(capacity) {
        return Err(Anomaly::from_code(crate::errors::CAPACITY, "Trace capacity must be positive"));
    }
    let shared = Arc::new(Shared {
        queue: Mutex::new(Queue {
            closed: false,
            spans: VecDeque::with_capacity(capacity),
            waker: None,
        }),
        capacity,
        sequence: AtomicU64::new(0),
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
        let trace_id = match parent {
            Some(parent) => parent.trace_id,
            None => u128::from(self.shared.next_id()).to_be_bytes(),
        };
        let span_id = self.shared.next_id().to_be_bytes();
        let mut span = OpenSpan {
            shared: Arc::clone(&self.shared),
            span: RecordedSpan {
                context: SpanContext { trace_id, span_id },
                parent,
                name: name.to_owned(),
                attributes: Vec::new(),
            },
        };
        for (name, value) in attributes {
            span.attribute(name, *value);
        }
        Some(Box::new(span))
    }
}

struct OpenSpan {
    shared: Arc<Shared>,
    span: RecordedSpan,
}

impl TraceSpan for OpenSpan {
    fn context(&self) -> SpanContext {
        self.span.context
    }

    fn attribute(&mut self, name: &str, value: TraceValue<'_>) {
        let value = match value {
            TraceValue::Text(value) => value.to_owned(),
            TraceValue::Integer(value) => value.to_string(),
            TraceValue::Unsigned(value) => crate::observe_step::unsigned_attr_clamped(value).to_string(),
            TraceValue::Boolean(value) => value.to_string(),
        };
        match self.span.attributes.iter_mut().find(|(existing, _)| existing == name) {
            Some((_, existing)) => *existing = value,
            None => self.span.attributes.push((name.to_owned(), value)),
        }
    }
}

impl Drop for OpenSpan {
    fn drop(&mut self) {
        let span = RecordedSpan {
            context: self.span.context,
            parent: self.span.parent,
            name: std::mem::take(&mut self.span.name),
            attributes: std::mem::take(&mut self.span.attributes),
        };
        let waker = {
            let mut queue = self.shared.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if !crate::observe_step::span_queue_accepts(queue.closed, queue.spans.len(), self.shared.capacity) {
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
    use std::task::Context;

    fn poll_ready<F: std::future::Future>(future: F) -> F::Output {
        let mut cx = Context::from_waker(Waker::noop());
        match pin!(future).poll(&mut cx) {
            Poll::Ready(output) => output,
            Poll::Pending => panic!("expected span receiver to be ready"),
        }
    }

    #[test]
    fn a_recorded_span_carries_its_parent_name_and_last_attribute_values() {
        let (recorder, mut spans) = trace_recording(4, true, false).unwrap();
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
        assert_eq!(poll_ready(spans.next()).unwrap().name, "rtdb.query");
        assert!(poll_ready(spans.next()).is_none());
    }

    #[test]
    fn a_full_recorder_drops_later_spans_and_a_closed_one_starts_none() {
        let (recorder, mut spans) = trace_recording(1, true, false).unwrap();
        drop(recorder.start(None, "first", &[]));
        drop(recorder.start(None, "second", &[]));
        recorder.close();
        assert!(recorder.start(None, "third", &[]).is_none());
        assert_eq!(poll_ready(spans.next()).unwrap().name, "first");
        assert!(poll_ready(spans.next()).is_none());
    }

    #[test]
    fn sequence_wrap_installs_the_identifier_that_was_returned() {
        let (recorder, _receiver) = trace_recording(1, true, false).unwrap();
        recorder.shared.sequence.store(u64::MAX - 1, Ordering::Relaxed);
        assert_eq!(recorder.shared.next_id(), u64::MAX);
        assert_eq!(recorder.shared.next_id(), 1);
        assert_eq!(recorder.shared.next_id(), 2);
    }

    #[test]
    fn recorded_identifiers_are_distinct_nonzero_and_round_trip_as_traceparent() {
        let (recorder, mut spans) = trace_recording(4, true, false).unwrap();
        let first = recorder.start(None, "first", &[]).unwrap();
        let second = recorder.start(None, "second", &[]).unwrap();
        let (first_context, second_context) = (first.context(), second.context());
        assert_ne!(first_context.trace_id, second_context.trace_id);
        assert_ne!(first_context.span_id, second_context.span_id);
        for context in [first_context, second_context] {
            assert_eq!(crate::parse_traceparent(&crate::format_traceparent(context)), Some(context));
        }
        drop(first);
        drop(second);
        recorder.close();
        assert_eq!(poll_ready(spans.next()).unwrap().context, first_context);
        assert_eq!(poll_ready(spans.next()).unwrap().context, second_context);
        assert!(poll_ready(spans.next()).is_none());
    }

    #[test]
    fn a_recorder_refuses_zero_capacity() {
        assert!(trace_recording(0, true, false).is_err());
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
