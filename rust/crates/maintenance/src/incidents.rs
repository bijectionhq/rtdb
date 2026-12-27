//! The incidents that maintenance raises, and the observer that raises them.

use std::sync::Arc;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_file_rewrite::findings::{MissedUnits, OutsideBounds, PATCH_OUTGROWN_TOTAL, ROWS_OUTSIDE_BOUNDS_TOTAL, UNITS_MISSED_TOTAL};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_value::error::Code;

use crate::failure::{CompactionFailure, CompactionObserver, LoggingCompactionObserver, Refused, RefusedFile, RemovalBehind, RemovalState};

/// Reports of a live file no rewrite could account for: one when it is refused, then one a minute while the file is live
/// and its database is planned here. The alert clears when the count stops rising.
pub const REWRITE_UNACCOUNTED_TOTAL: &str = "rtdb_rewrite_unaccounted_total";

/// Reports of a file with a cell that no reader decodes and that a rewrite copied as it was stored, one for each file that a
/// rewrite reads. The copy has the cell too, so a file is reported again with each rewrite until the row is erased.
pub const UNREAD_CELL_TOTAL: &str = "rtdb_unread_cell_total";

/// Reports of a job, no compaction, to which no worker gave a usable reply: one when it is refused, then one a minute while a
/// plan wants the job. The alert clears when the count stops rising.
pub const JOB_UNUSABLE_REPLY_TOTAL: &str = "rtdb_job_unusable_reply_total";

/// Maintenance jobs refused because the node or worker that built them had not the memory. A table whose compactions are
/// refused so gathers files until its writes are refused as a compaction backlog.
pub const JOB_MEMORY_TOTAL: &str = "rtdb_job_memory_total";

/// Maintenance jobs that were built but took longer than the claim on their uploads allows, so nothing was published.
pub const JOB_LATE_TOTAL: &str = "rtdb_job_late_total";

/// Reports of a table whose index sections have stayed without a build for 15 minutes, then one a minute while the builds go on
/// failing. A new index of the table is not complete until then.
pub const SECTION_UNBUILT_TOTAL: &str = "rtdb_section_unbuilt_total";

/// Reports of a warm run with a value that Parquet cannot hold, which stays warm: one when its move is refused, then one a
/// minute while the run is live and its database is planned here.
pub const COLD_RUN_REFUSED_TOTAL: &str = "rtdb_cold_run_refused_total";

/// Reports of a physical removal that is projected past a legal deadline, at the configured or at the measured rate: one when
/// it falls behind, then one a minute while it is planned here and stays behind. Writes still pass.
pub const ERASURE_BEHIND_TOTAL: &str = "rtdb_erasure_behind_total";

/// Reports of a database whose writes are refused, because its removal stayed behind after its rewrites ran first: one when the
/// refusals begin, then one a minute while they last. Erases still pass. It goes on while only the tables that could not be read
/// refuse theirs, and names them.
pub const ERASURE_THROTTLE_TOTAL: &str = "rtdb_erasure_throttle_total";

/// Metric name and anomaly code of each series that a rewrite raises, on a node and on a compaction worker.
pub const REWRITE_METRICS: [(&str, Code); 3] = [
    (ROWS_OUTSIDE_BOUNDS_TOTAL, rtdb_file_rewrite::errors::OUTSIDE_BOUNDS),
    (UNITS_MISSED_TOTAL, rtdb_file_rewrite::errors::UNITS_MISSED),
    (UNREAD_CELL_TOTAL, crate::errors::UNREAD_CELL),
];

const JOB_FAILED_TOTAL: &str = "rtdb_compaction_failed_total";

/// Metric name and anomaly code of each other series, which the node that plans maintenance raises.
pub const PLANNING_METRICS: [(&str, Code); 10] = [
    (JOB_FAILED_TOTAL, crate::errors::JOB_FAILED),
    (REWRITE_UNACCOUNTED_TOTAL, crate::errors::UNACCOUNTED),
    (PATCH_OUTGROWN_TOTAL, rtdb_ipc::errors::PATCHED_PAGE_OUTGROWN),
    (JOB_UNUSABLE_REPLY_TOTAL, crate::errors::UNUSABLE_REPLY),
    (JOB_MEMORY_TOTAL, crate::errors::JOB_MEMORY),
    (JOB_LATE_TOTAL, crate::errors::JOB_LATE),
    (SECTION_UNBUILT_TOTAL, crate::errors::SECTION_UNBUILT),
    (COLD_RUN_REFUSED_TOTAL, crate::errors::STAYS_WARM),
    (ERASURE_BEHIND_TOTAL, rtdb_catalog::errors::ERASURE_BEHIND),
    (ERASURE_THROTTLE_TOTAL, rtdb_catalog::errors::ERASURE_BEHIND),
];

/// Passive: raises an incident for each file a rewrite refuses, each page with rows outside its recorded time bounds, each run that cannot move to the cold tier, each job without a
/// usable reply, refused for memory or too late, each table whose index sections stay unbuilt and each removal that is behind,
/// and logs failed jobs.
pub struct CompactionIncidents(Arc<dyn IncidentSink>);

impl CompactionIncidents {
    pub fn new(incidents: Arc<dyn IncidentSink>) -> Self { Self(incidents) }
}

impl CompactionObserver for CompactionIncidents {
    fn failed(&self, failure: &CompactionFailure) {
        LoggingCompactionObserver.failed(failure);
        self.0.record(Incident::new(JOB_FAILED_TOTAL, crate::errors::JOB_FAILED.name, format!(
            "Compaction of {} into {} failed with {}", failure.table, failure.output_trie_key, failure.anomaly_code,
        )));
    }

    fn refused(&self, refused: &Refused) {
        let (metric, code) = match refused {
            Refused::File(_) | Refused::Table(_) => (REWRITE_UNACCOUNTED_TOTAL, crate::errors::UNACCOUNTED),
            Refused::Job(_) => (JOB_UNUSABLE_REPLY_TOTAL, crate::errors::UNUSABLE_REPLY),
            Refused::Memory(_) => (JOB_MEMORY_TOTAL, crate::errors::JOB_MEMORY),
            Refused::Late(_) => (JOB_LATE_TOTAL, crate::errors::JOB_LATE),
            Refused::Section(_) => (SECTION_UNBUILT_TOTAL, crate::errors::SECTION_UNBUILT),
            Refused::Graduation(_) => (COLD_RUN_REFUSED_TOTAL, crate::errors::STAYS_WARM),
        };
        self.0.record(Incident::new(metric, code.name, refused.to_string())
            .with_database(refused.database().to_string()));
    }

    fn removal_behind(&self, behind: &RemovalBehind) {
        let metric = if throttled(behind.state) { ERASURE_THROTTLE_TOTAL } else { ERASURE_BEHIND_TOTAL };
        self.0.record(Incident::new(metric, rtdb_catalog::errors::ERASURE_BEHIND.name, behind.to_string())
            .with_database(behind.database.to_string()));
    }

    fn outside_bounds(&self, found: &OutsideBounds) {
        self.0.record(found.incident());
    }

    fn units_missed(&self, missed: &MissedUnits) {
        self.0.record(missed.incident());
    }

    fn unread_cell(&self, held: &RefusedFile) {
        self.0.record(Incident::new(UNREAD_CELL_TOTAL, crate::errors::UNREAD_CELL.name, held.carried().to_string())
            .with_database(held.database.to_string()));
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (state is WritesRefused || state is TablesRefused),
))]
fn throttled(state: RemovalState) -> bool {
    match state {
        RemovalState::Slow { .. } | RemovalState::Late | RemovalState::Unread => false,
        RemovalState::WritesRefused | RemovalState::TablesRefused => true,
    }
}

#[cfg(test)]
#[test]
fn throttle_reports_both_scopes_of_refusal_but_no_projection() {
    assert!(throttled(RemovalState::WritesRefused));
    assert!(throttled(RemovalState::TablesRefused));
    assert!(!throttled(RemovalState::Unread));
    assert!(!throttled(RemovalState::Late));
    assert!(!throttled(RemovalState::Slow { measured: 1 }));
}
