//! Opt-in counters for Arrow ownership and representation boundaries.

use std::cell::Cell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};

#[derive(Default)]
pub struct Measures {
    pub layout: Option<&'static str>,
    pub fallback_reason: Option<&'static str>,
    pub rows: Option<usize>,
    pub encoded_bytes: Option<usize>,
    pub copied_bytes: Option<usize>,
    pub new_backing_bytes: Option<usize>,
    pub reservation_bytes: Option<usize>,
    pub input_buffer: Option<usize>,
    pub output_buffer: Option<usize>,
}

pub trait Observer: Send + Sync {
    fn sample(&self) -> Option<(u128, u64)>;
    fn record(&self, sample: Sample, edge: &'static str, measures: Measures);
}

static OBSERVER: OnceLock<&'static dyn Observer> = OnceLock::new();

pub fn install(observer: &'static dyn Observer) {
    let _ = OBSERVER.set(observer);
}

#[derive(Clone, Copy)]
pub struct Sample {
    pub session: u128,
    pub operation: u64,
    pub parent: Option<TraceParent>,
    observer: &'static dyn Observer,
}

/// The W3C trace context of the request an operation serves, so events from
/// Bijection and RTDB join per request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceParent {
    trace: u128,
    span: u64,
    flags: u8,
}

impl TraceParent {
    pub fn parse(value: &str) -> Option<Self> {
        let mut parts = value.split('-');
        let (Some("00"), Some(trace), Some(span), Some(flags), None) =
            (parts.next(), parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return None;
        };
        if trace.len() != 32 || span.len() != 16 || flags.len() != 2 {
            return None;
        }
        Some(Self {
            trace: u128::from_str_radix(trace, 16).ok().filter(|trace| *trace != 0)?,
            span: u64::from_str_radix(span, 16).ok().filter(|span| *span != 0)?,
            flags: u8::from_str_radix(flags, 16).ok()?,
        })
    }
}

impl fmt::Display for TraceParent {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "00-{:032x}-{:016x}-{:02x}", self.trace, self.span, self.flags)
    }
}

thread_local! {
    static CURRENT: Cell<Option<TraceParent>> = const { Cell::new(None) };
}

/// The trace context installed on this thread by [`scope`].
pub fn current() -> Option<TraceParent> {
    CURRENT.with(Cell::get)
}

/// Runs `body` with `parent` as the current trace context, restoring the
/// previous one afterwards, including on unwind.
pub fn scope<R>(parent: Option<TraceParent>, body: impl FnOnce() -> R) -> R {
    struct Restore(Option<TraceParent>);
    impl Drop for Restore {
        fn drop(&mut self) {
            CURRENT.with(|current| current.set(self.0));
        }
    }
    let _restore = Restore(CURRENT.with(|current| current.replace(parent)));
    body()
}

/// A future that keeps the trace context it was created under while it is
/// polled, for work moved to another task.
pub struct Traced<F> {
    inner: F,
    parent: Option<TraceParent>,
}

pub fn traced<F: Future>(inner: F) -> Traced<F> {
    Traced { inner, parent: current() }
}

impl<F: Future> Future for Traced<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<F::Output> {
        let parent = self.parent;
        // SAFETY: `inner` is structurally pinned: it is never moved out of `Traced`.
        let inner = unsafe { self.map_unchecked_mut(|traced| &mut traced.inner) };
        scope(parent, || inner.poll(context))
    }
}

pub fn sample() -> Option<Sample> {
    let observer = *OBSERVER.get()?;
    let (session, operation) = observer.sample()?;
    Some(Sample { session, operation, parent: current(), observer })
}

impl Sample {
    /// Buffer numbers can follow the same backing through a slice or ownership transfer within this operation.
    pub fn record(self, edge: &'static str, measures: Measures) {
        self.observer.record(self, edge, measures);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PARENT: &str = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";

    #[test]
    fn traceparent_round_trips_and_rejects_invalid_headers() {
        let parent = TraceParent::parse(PARENT).unwrap();
        assert_eq!(parent.to_string(), PARENT);
        for invalid in [
            "",
            "01-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
            "00-00000000000000000000000000000000-0123456789abcdef-01",
            "00-0123456789abcdef0123456789abcdef-0000000000000000-01",
            "00-0123456789abcdef0123456789abcde-0123456789abcdef-01",
            "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01-00",
            "00-0123456789abcdef0123456789abcdeg-0123456789abcdef-01",
        ] {
            assert_eq!(TraceParent::parse(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn scope_restores_the_enclosing_trace_context_even_on_unwind() {
        let outer = TraceParent::parse(PARENT);
        let inner = TraceParent::parse("00-ffffffffffffffffffffffffffffffff-ffffffffffffffff-00");
        scope(outer, || {
            scope(inner, || assert_eq!(current(), inner));
            assert_eq!(current(), outer);
            assert!(std::panic::catch_unwind(|| scope(inner, || panic!("unwind"))).is_err());
            assert_eq!(current(), outer);
        });
        assert_eq!(current(), None);
    }

    #[test]
    fn traced_future_keeps_its_trace_context_when_polled_on_another_thread() {
        let parent = TraceParent::parse(PARENT);
        let mut future = scope(parent, || traced(std::future::poll_fn(|_| Poll::Ready(current()))));
        let seen = std::thread::spawn(move || {
            let mut context = Context::from_waker(std::task::Waker::noop());
            Pin::new(&mut future).poll(&mut context)
        })
        .join()
        .unwrap();
        assert_eq!(seen, Poll::Ready(parent));
    }
}
