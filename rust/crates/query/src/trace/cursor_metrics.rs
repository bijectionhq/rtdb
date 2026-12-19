use std::{sync::Arc, time::Duration};

use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_observe::{TraceSpan, TraceValue};

pub(crate) struct CursorPull {
    monotonic: Arc<dyn Monotonic>,
    started: Tick,
}

impl CursorPull {
    pub(crate) fn start(monotonic: Arc<dyn Monotonic>) -> Self {
        let started = monotonic.now();
        Self { monotonic, started }
    }

    pub(crate) fn elapsed(&self) -> Duration {
        self.monotonic.now().saturating_duration_since(self.started)
    }
}

pub(super) struct CursorTiming {
    monotonic: Arc<dyn Monotonic>,
    total: Duration,
    first: Option<Duration>,
    rows: u64,
    pulls: u64,
}

impl CursorTiming {
    pub(super) fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { monotonic, total: Duration::ZERO, first: None, rows: 0, pulls: 0 }
    }

    pub(super) fn pull(&self) -> CursorPull { CursorPull::start(Arc::clone(&self.monotonic)) }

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
