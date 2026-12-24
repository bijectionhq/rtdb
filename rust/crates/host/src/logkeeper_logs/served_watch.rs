//! Tells an operator of a served log that does not come back.
//!
//! No loss can be declared for a served log. If its segment has lost its keepers for good, the node keeps no new claim: what
//! it serves of an open segment fails, on every database that it writes, until its process ends. The next process has
//! another node ID, and so an empty served log of its own. A node that was told of here ends itself where it can
//! ([`super::leaving`]).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::SegmentId;
use logkeeper_contract::effects::Monotonic;
use rtdb_budget::memory::MemoryBudget;
use rtdb_effects::HeldSince;
use rtdb_log::served::{Break, Revocations};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_value::error::Result;

/// `monitoring/rtdb-alerts.yml` names it.
const FAILING_SECONDS: &str = "rtdb_served_log_failing_seconds";

/// How long a break lasts before an operator is told. A takeover of the log and a restart of a keeper take less.
const TOLD_AFTER: Duration = Duration::from_secs(60);
const LOOK_EVERY: Duration = Duration::from_secs(5);
/// How long the look for the segment's name takes at most. The line is logged without it.
const HEAD_WITHIN: Duration = Duration::from_secs(5);

struct Seen {
    number: u64,
    since: HeldSince,
    told: bool,
    segment: Option<SegmentId>,
}

/// Active Object: the breaks of this node's served log, by its own clock.
pub(crate) struct ServedLogWatch {
    node: String,
    revocations: Arc<Revocations>,
    clock: Arc<dyn Monotonic>,
    seen: parking_lot::Mutex<Option<Seen>>,
}

impl ServedLogWatch {
    pub(crate) fn new(node: String, revocations: Arc<Revocations>, clock: Arc<dyn Monotonic>) -> Self {
        Self { node, revocations, clock, seen: parking_lot::Mutex::new(None) }
    }

    /// The break that stands and how long it was seen. Another break than the one seen before starts anew.
    fn standing(&self) -> Option<(Break, Duration)> {
        let mut seen = self.seen.lock();
        let Some(standing) = self.revocations.broken() else {
            *seen = None;
            return None;
        };
        let held = match seen.take() {
            Some(held) if held.number == standing.number => held,
            _ => Seen { number: standing.number, since: HeldSince::now(self.clock.as_ref()), told: false, segment: None },
        };
        let lasted = held.since.elapsed(self.clock.as_ref());
        *seen = Some(held);
        Some((standing, lasted))
    }

    fn told(&self, number: u64) -> bool {
        self.seen.lock().as_ref().is_some_and(|seen| seen.number == number && seen.told)
    }

    /// The break that an operator was told of, and how long it has been seen.
    pub(super) fn told_break(&self) -> Option<(u64, Duration)> {
        self.standing().filter(|(now, _)| self.told(now.number)).map(|(now, lasted)| (now.number, lasted))
    }

    /// Tells of a break once, when it has lasted for [`TOLD_AFTER`]. Answers whether it told.
    pub(super) async fn look(&self) -> bool {
        let Some((standing, lasted)) = self.standing() else { return false };
        if lasted < TOLD_AFTER || self.told(standing.number) {
            return false;
        }
        let segment = tokio::time::timeout(HEAD_WITHIN, self.revocations.segment()).await
            .ok().and_then(Result::ok).flatten();
        // The log can have come back while the head was read.
        let Some((standing, lasted)) = self.standing().filter(|(now, _)| now.number == standing.number) else { return false };
        if let Some(seen) = self.seen.lock().as_mut().filter(|seen| seen.number == standing.number) {
            seen.told = true;
            seen.segment = segment;
        }
        tracing::error!(
            target: "rtdb::incident",
            node = %self.node, served_log = %self.revocations.database(),
            segment = segment.map_or_else(|| "unknown".to_owned(), |segment| segment.to_string()),
            seconds = lasted.as_secs(), code = standing.code.unwrap_or("no answer"),
            "The served log of this node does not open or takes no record, so reads of an open segment fail on every database that this node writes. If no other node reports it, the node ends itself within minutes, and if it does not, stop the ECS task whose ID is the node ID",
        );
        true
    }

    /// Looks until cancelled.
    pub(crate) async fn run(&self, cancellation: tokio_util::sync::CancellationToken) {
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return,
                () = tokio::time::sleep(LOOK_EVERY) => {}
            }
            self.look().await;
        }
    }

    /// The gauge of this watch: the seconds that the break lasts, 0 where none stands. Once an operator was told, the label
    /// `segment` names the served segment.
    pub(crate) fn register(self: &Arc<Self>, metrics: &crate::metrics::Registry) -> Result<crate::metrics::MetricRegistration> {
        let gauge = Failing { watch: Arc::clone(self), memory: Arc::clone(metrics.memory()) };
        metrics.register_provider(Arc::new(gauge), crate::metrics::MetricScope::Process)
    }
}

struct Failing {
    watch: Arc<ServedLogWatch>,
    memory: Arc<MemoryBudget>,
}

impl CatalogMetrics for Failing {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let reservation = self.memory.reserve(1024)?;
        let lasted = self.watch.standing().map_or(Duration::ZERO, |(_, lasted)| lasted);
        let segment = self.watch.seen.lock().as_ref().and_then(|seen| seen.segment);
        let tags = segment.map(|segment| ("segment".to_owned(), segment.to_string())).into_iter().collect::<BTreeMap<_, _>>();
        Ok(CatalogRows::new(vec![CatalogMetric::Gauge {
            name: FAILING_SECONDS.into(), tags, unit: None, value: lasted.as_secs_f64(),
        }], reservation))
    }
}
