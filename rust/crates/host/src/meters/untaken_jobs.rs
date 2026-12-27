#[path = "untaken_jobs_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod untaken_jobs_step;

use std::{collections::BTreeMap, sync::Arc};

use rtdb_maintenance::jobs::UntakenJobs;
use rtdb_value::error::Result;

/// `monitoring/rtdb-alerts.yml` names this series and its `kind`.
const JOB_UNTAKEN_TOTAL: &str = "rtdb_job_untaken_total";

/// Exports the jobs that no worker took, by the kind of the job. No series names a database.
pub(crate) fn register_untaken_jobs(
    metrics: &rtdb_telemetry::metrics::Registry, jobs: Arc<UntakenJobs>,
) -> Result<rtdb_telemetry::metrics::MetricRegistration> {
    metrics.register_observed_counters(
        series(&jobs),
        Arc::new(move || untaken_jobs_step::counts(&jobs.totals())),
        rtdb_telemetry::metrics::MetricScope::Process,
    )
}

fn series(jobs: &UntakenJobs) -> Vec<rtdb_telemetry::metrics::ObservedSeries> {
    untaken_jobs_step::kinds(&jobs.totals()).into_iter().map(|kind| rtdb_telemetry::metrics::ObservedSeries {
        name: JOB_UNTAKEN_TOTAL,
        tags: BTreeMap::from([("kind".into(), kind.into())]),
    }).collect()
}

#[cfg(test)]
#[test]
fn each_kind_of_job_has_a_series_that_names_only_the_kind() {
    let series = series(&UntakenJobs::default());
    for kind in ["compaction", "artefact", "sections", "cold_offload", "cold_sections", "cold_erasure"] {
        let tags = BTreeMap::from([("kind".to_owned(), kind.to_owned())]);
        assert_eq!(series.iter().filter(|series| series.name == "rtdb_job_untaken_total" && series.tags == tags).count(), 1, "{kind}");
    }
}
