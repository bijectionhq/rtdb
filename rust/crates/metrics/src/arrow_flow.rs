use std::fmt;
use std::io::{self, Write};
use std::num::NonZeroU64;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::UNIX_EPOCH;

use rtdb_columnar::arrow_flow::{self, Measures, Observer, Sample, TraceParent};
use rtdb_budget::runtime::HostClock;

struct Stderr {
    every: NonZeroU64,
    session: u128,
    next: AtomicU64,
}

pub fn install(clock: &dyn HostClock) {
    static STDERR: OnceLock<Option<Stderr>> = OnceLock::new();
    if let Some(observer) = STDERR.get_or_init(|| {
        let every = std::env::var("BIJECTION_ARROW_FLOW_SAMPLE_EVERY").ok()?.parse().ok()?;
        let session = clock.wall_now().duration_since(UNIX_EPOCH).ok()?.as_nanos();
        Some(Stderr { every, session, next: AtomicU64::new(0) })
    }) {
        arrow_flow::install(observer);
    }
}

struct Parent(Option<TraceParent>);

impl fmt::Display for Parent {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(parent) => fmt::Display::fmt(&parent, out),
            None => Ok(()),
        }
    }
}

struct Number(Option<usize>);

impl fmt::Display for Number {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            Some(value) => fmt::Display::fmt(&value, out),
            None => out.write_str("null"),
        }
    }
}

impl Observer for Stderr {
    fn sample(&self) -> Option<(u128, u64)> {
        let operation = self.next.fetch_add(1, Ordering::Relaxed);
        operation.is_multiple_of(self.every.get()).then_some((self.session, operation))
    }

    fn record(&self, sample: Sample, edge: &'static str, measures: Measures) {
        // One write per record keeps it whole when stdout shares the descriptor.
        let line = format!(
            concat!(
                "arrow-flow {{\"version\":1,\"process\":{},\"session\":\"{}\",\"operation\":{},",
                "\"edge\":\"{}\",\"traceparent\":\"{}\",\"rows\":{},\"encoded_bytes\":{},\"copied_bytes\":{},",
                "\"new_backing_bytes\":{},\"reservation_bytes\":{},",
                "\"input_buffer\":{},\"output_buffer\":{},\"layout\":\"{}\",\"fallback_reason\":\"{}\"}}\n"
            ),
            std::process::id(),
            sample.session,
            sample.operation,
            edge,
            Parent(sample.parent),
            Number(measures.rows),
            Number(measures.encoded_bytes),
            Number(measures.copied_bytes),
            Number(measures.new_backing_bytes),
            Number(measures.reservation_bytes),
            Number(measures.input_buffer),
            Number(measures.output_buffer),
            measures.layout.unwrap_or_default(),
            measures.fallback_reason.unwrap_or_default(),
        );
        let _ = io::stderr().lock().write_all(line.as_bytes());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stderr_observer_samples_at_the_configured_interval() {
        let observer = Stderr { every: NonZeroU64::new(2).unwrap(), session: 11, next: AtomicU64::new(0) };
        assert_eq!(observer.sample(), Some((11, 0)));
        assert_eq!(observer.sample(), None);
        assert_eq!(observer.sample(), Some((11, 2)));
    }
}
