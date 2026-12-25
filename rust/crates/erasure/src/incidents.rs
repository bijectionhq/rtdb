//! Operational incident metrics emitted by erasure.

use rtdb_reclaim::IncidentKind;

pub use rtdb_reclaim::physical::{
    BIRTH_RECORD_LOST_TOTAL, CLOSED_UNITS_SHORT_TOTAL, DISPOSAL_WAITS_TOTAL, DISPOSED_UNREAD_TOTAL, DROP_UNREADABLE_LATE_TOTAL, FRAMES_HELD_LATE_TOTAL, IMAGES_HELD_LATE_TOTAL, ISSUER_UNRESOLVED_TOTAL, LEDGER_SHORT_TOTAL, LEDGER_SILENT_TOTAL, LOST_OBJECT_NEEDED_TOTAL, LOST_PAGE_TOTAL, LOST_REGION_HELD_TOTAL, METRICS, OBJECT_UNSETTLED_TOTAL, OWED_ERASE_TOTAL, PASS_CONTENDED_TOTAL,
    PASS_FAILED_NEAR_DEADLINE_TOTAL, POSTINGS_HELD_LATE_TOTAL, PUNCTURE_LATE_TOTAL, PUNCTURE_UNJUDGED_TOTAL, RECOVERY_POINT_LOST_TOTAL, SEGMENT_UNDROPPED_TOTAL, REACHED_PAST_DEADLINE_TOTAL,
    SUSPENDED_SEGMENT_UNREAD_TOTAL, UNITS_UNREAD_TOTAL, UNSEALED_TOTAL, UPLOAD_UNROOTED_TOTAL,
};

pub(crate) fn record(
    sink: &dyn rtdb_observe::IncidentSink, kind: IncidentKind, database: Option<uuid::Uuid>, detail: String,
) {
    let mut incident = rtdb_observe::Incident::new(kind.metric(), crate::errors::ERASURE_INCIDENT.name, detail);
    incident.database = database.map(|database| database.to_string());
    sink.record(incident);
}
