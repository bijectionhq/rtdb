use std::{collections::BTreeMap, sync::Arc};

use rtdb_cell_due::due_runner::{DueRunner, TimerFailureCounters};
use rtdb_value::error::Result;

/// `monitoring/rtdb-alerts.yml` names this series, its `kind` and the phase `overdue`.
const DUE_FAILURES_TOTAL: &str = "rtdb_due_failures_total";

/// Exports the failed attempts of a node's dues, by the kind of the due and its phase. No series names a database.
pub(crate) fn register_due_failures(
    metrics: &crate::metrics::Registry, runner: Arc<DueRunner>,
) -> Result<crate::metrics::MetricRegistration> {
    metrics.register_observed_counters(
        series(runner.failures()),
        Arc::new(move || runner.failures().totals().map(|(_, _, total)| total).collect()),
        crate::metrics::MetricScope::Process,
    )
}

fn series(failures: &TimerFailureCounters) -> Vec<crate::metrics::ObservedSeries> {
    failures.totals().map(|(kind, phase, _)| crate::metrics::ObservedSeries {
        name: DUE_FAILURES_TOTAL,
        tags: BTreeMap::from([("kind".into(), kind.into()), ("phase".into(), phase.into())]),
    }).collect()
}

#[cfg(test)]
#[test]
fn each_kind_of_due_has_an_overdue_series_that_names_only_the_kind() {
    let series = series(&TimerFailureCounters::default());
    for kind in rtdb_cell_due::due_queue::DueKind::ALL {
        let tags = BTreeMap::from([("kind".to_owned(), kind.as_str().to_owned()), ("phase".to_owned(), "overdue".to_owned())]);
        assert_eq!(series.iter().filter(|series| series.name == "rtdb_due_failures_total" && series.tags == tags).count(), 1, "{kind:?}");
    }
}
