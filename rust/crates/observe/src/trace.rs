use std::time::{Duration, Instant, SystemTime};

use rtdb_budget::runtime::HostClock;

pub struct CursorPull {
    clock: &'static dyn HostClock,
    started: Instant,
}

impl CursorPull {
    pub fn start(clock: &'static dyn HostClock) -> Self {
        Self { clock, started: clock.steady_now() }
    }

    pub fn elapsed(&self) -> Duration {
        self.clock.steady_now().saturating_duration_since(self.started)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SpanContext { pub trace_id: [u8; 16], pub span_id: [u8; 8] }

#[derive(Clone, Copy, Debug)]
pub enum TraceValue<'a> { Text(&'a str), Integer(i64), Unsigned(u64), Boolean(bool) }

/// An owned span ends once when dropped; attributes are copied before each call returns.
/// `end_at` sets the recorded end instant and does not release the span's owned data.
pub trait TraceSpan: Send {
    fn context(&self) -> SpanContext;
    fn attribute(&mut self, name: &str, value: TraceValue<'_>);
    fn end_at(&mut self, end: SystemTime);
}

/// Starts spans synchronously without waiting for export; allocation admission may decline a span.
/// Completed spans may be dropped when the export queue is full.
/// Implementations must not panic or retain borrowed attribute data.
pub trait Tracer: Send + Sync {
    fn query_enabled(&self) -> bool;
    fn transaction_enabled(&self) -> bool;
    fn start(&self, parent: Option<SpanContext>, name: &str, attributes: &[(&str, TraceValue<'_>)]) -> Option<Box<dyn TraceSpan>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{OnceLock, atomic::{AtomicU64, Ordering}};

    struct Clock {
        origin: OnceLock<Instant>,
        millis: AtomicU64,
    }

    impl HostClock for Clock {
        fn runtime_now(&self) -> Instant { panic!("cursor pulls use steady time") }
        fn steady_now(&self) -> Instant {
            *self.origin.get_or_init(Instant::now) + Duration::from_millis(self.millis.load(Ordering::Relaxed))
        }
        fn wall_now(&self) -> SystemTime { panic!("cursor pulls use steady time") }
    }

    #[test]
    fn cursor_pull_measures_elapsed_time_from_the_supplied_clock() {
        static CLOCK: Clock = Clock { origin: OnceLock::new(), millis: AtomicU64::new(0) };
        let pull = CursorPull::start(&CLOCK);
        CLOCK.millis.store(12, Ordering::Relaxed);
        assert_eq!(pull.elapsed(), Duration::from_millis(12));
    }
}
