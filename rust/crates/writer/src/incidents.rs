//! Operational incident metrics emitted by writer.

use std::sync::Arc;

use rtdb_maintenance::{CompactionFailure, CompactionObserver, LoggingCompactionObserver, Refused};
use rtdb_observe::{Incident, IncidentSink};
use rtdb_value::error::Code;

/// Appends a keeper answered as equivocation (Logkeeper's `Refusal::Equivocated` or `UnknownCause::Equivocated`).
pub const WRITER_EQUIVOCATED_TOTAL: &str = "rtdb_writer_equivocated_total";
/// Records past a suspension's fence that commit more than erasure, which no write path admits.
pub const SUSPENSION_NON_ERASE_RECORD_TOTAL: &str = "rtdb_suspension_non_erase_record_total";

/// A boundary root that did not publish, pinning the sealed segments below it and their keys (retire-root Q5).
pub const BOUNDARY_ROOT_PENDING_TOTAL: &str = "rtdb_boundary_root_pending_total";

/// Reports of a live file no rewrite could account for: one when it is refused, then one a minute while the file is live
/// and its database is planned here. The alert clears when the count stops rising.
pub const REWRITE_UNACCOUNTED_TOTAL: &str = "rtdb_rewrite_unaccounted_total";

/// Replies to an erase, first or retried, that came too late to certify its in-flight bound. The erase stands.
pub const ERASE_ACKNOWLEDGED_LATE_TOTAL: &str = "rtdb_erase_acknowledged_late_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 5] = [
    (WRITER_EQUIVOCATED_TOTAL, crate::errors::WRITER_EQUIVOCATED),
    (SUSPENSION_NON_ERASE_RECORD_TOTAL, crate::errors::SUSPENSION_NON_ERASE_RECORD),
    (BOUNDARY_ROOT_PENDING_TOTAL, crate::errors::BOUNDARY_ROOT_PENDING),
    (REWRITE_UNACCOUNTED_TOTAL, rtdb_maintenance::errors::UNACCOUNTED),
    (ERASE_ACKNOWLEDGED_LATE_TOTAL, rtdb_fold_core::errors::ERASE_ACKNOWLEDGED_LATE),
];

/// Passive: raises an incident for each file a rewrite refuses, and logs failed jobs.
pub struct CompactionIncidents(Arc<dyn IncidentSink>);

impl CompactionIncidents {
    pub fn new(incidents: Arc<dyn IncidentSink>) -> Self { Self(incidents) }
}

impl CompactionObserver for CompactionIncidents {
    fn failed(&self, failure: &CompactionFailure) { LoggingCompactionObserver.failed(failure); }

    fn refused(&self, refused: &Refused) {
        self.0.record(Incident::new(REWRITE_UNACCOUNTED_TOTAL, rtdb_maintenance::errors::UNACCOUNTED.name, refused.to_string())
            .with_database(refused.database().to_string()));
    }
}
