use std::{sync::Arc, time::Duration};

use bijection_effects::{Monotonic, Tick};
use rtdb_observe::{TraceSpan, TraceValue};

#[path = "cursor_metrics_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor_metrics_step;
use cursor_metrics_step as step;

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
    counts: step::Pulls,
}

impl CursorTiming {
    pub(super) fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        Self { monotonic, total: Duration::ZERO, first: None, counts: step::unpulled() }
    }

    pub(super) fn pull(&self) -> CursorPull { CursorPull::start(Arc::clone(&self.monotonic)) }

    pub(super) fn completed(&mut self, pull: CursorPull, rows: Option<usize>) {
        self.record_duration(pull.elapsed(), rows);
    }

    pub(super) fn record_duration(&mut self, elapsed: Duration, rows: Option<usize>) {
        self.total = self.total.saturating_add(elapsed);
        self.first = step::first_pull(self.first, elapsed, rows.is_some());
        self.counts = step::counted(self.counts, rows);
    }

    pub(super) fn record_attributes(&self, span: &mut dyn TraceSpan, pages: bool) {
        span.attribute("cursor.total_time_ms", millis(self.total));
        if let Some(first) = self.first {
            span.attribute(step::first_name(pages), millis(first));
        }
        span.attribute(step::count_name(pages), TraceValue::Unsigned(self.counts.pulls));
        span.attribute("cursor.row_count", TraceValue::Unsigned(self.counts.rows));
    }
}

fn millis(elapsed: Duration) -> TraceValue<'static> { TraceValue::Unsigned(step::told_millis(elapsed.as_millis())) }
