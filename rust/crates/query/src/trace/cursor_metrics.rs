use std::time::{Duration, Instant};

use rtdb_observe::{TraceSpan, TraceValue};
use rtdb_budget::runtime::HostClock;

pub(crate) struct CursorPull {
    clock: &'static dyn HostClock,
    started: Instant,
}

impl CursorPull {
    pub(crate) fn start(clock: &'static dyn HostClock) -> Self {
        Self { clock, started: clock.steady_now() }
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.clock.steady_now().saturating_duration_since(self.started)
    }
}

pub(super) struct CursorTiming {
    clock: &'static dyn HostClock,
    total: Duration,
    first: Option<Duration>,
    rows: u64,
    pulls: u64,
}

impl CursorTiming {
    pub(super) fn new(clock: &'static dyn HostClock) -> Self {
        Self { clock, total: Duration::ZERO, first: None, rows: 0, pulls: 0 }
    }

    pub(super) fn pull(&self) -> CursorPull { CursorPull::start(self.clock) }

    pub(super) fn completed(&mut self, pull: CursorPull, rows: Option<usize>) {
        self.record_duration(pull.elapsed(), rows);
    }

    pub(super) fn record_duration(&mut self, elapsed: Duration, rows: Option<usize>) {
        self.total = self.total.saturating_add(elapsed);
        if let Some(rows) = rows {
            self.first.get_or_insert(elapsed);
            self.rows = self.rows.saturating_add(rows as u64);
            self.pulls = self.pulls.saturating_add(1);
        }
    }

    pub(super) fn record_attributes(&self, span: &mut dyn TraceSpan, pages: bool) {
        let millis = |elapsed: Duration| TraceValue::Unsigned(elapsed.as_millis().min(u64::MAX as u128) as u64);
        span.attribute("cursor.total_time_ms", millis(self.total));
        if let Some(first) = self.first {
            let name = if pages { "cursor.time_to_first_page_ms" } else { "cursor.time_to_first_pull_ms" };
            span.attribute(name, millis(first));
        }
        span.attribute(if pages { "cursor.page_count" } else { "cursor.pull_count" }, TraceValue::Unsigned(self.pulls));
        span.attribute("cursor.row_count", TraceValue::Unsigned(self.rows));
    }
}
