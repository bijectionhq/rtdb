//! Operational incident metrics emitted by erasure.

use rtdb_value::error::Code;

/// Erase jobs whose punctures landed after `erase_by - L_KEY`.
pub const PUNCTURE_LATE_TOTAL: &str = "rtdb_erasure_puncture_late_total";
/// Landings of an erase job's punctures that no keeper witness could judge against `erase_by - L_KEY` when they landed.
pub const PUNCTURE_UNJUDGED_TOTAL: &str = "rtdb_erasure_puncture_unjudged_total";
/// Files an erase condemned that a live database still reached past the erase's `erase_by`.
pub const REACHED_PAST_DEADLINE_TOTAL: &str = "rtdb_erasure_reached_past_deadline_total";
/// Files an erase job refused to rewrite because a page of theirs was punctured with no successor.
pub const LOST_PAGE_TOTAL: &str = "rtdb_erasure_lost_page_total";
/// Objects an erase job or its audit reached stored unsealed, which no puncture can make unreadable.
pub const UNSEALED_TOTAL: &str = "rtdb_erasure_unsealed_total";
/// Erase job passes refused because the erase's issuer, disposed, has no root to scope its replacements by while a
/// descendant or an unborn fork still reads its files.
pub const ISSUER_UNRESOLVED_TOTAL: &str = "rtdb_erasure_issuer_unresolved_total";
/// Erase passes that, within the margin of the erase's deadline, lost every swap to another pass's successor.
pub const PASS_CONTENDED_TOTAL: &str = "rtdb_erasure_pass_contended_total";
/// Erase passes that failed, for any reason but a lost swap or another incident, within the margin of the deadline
/// of an erase they still owed.
pub const PASS_FAILED_NEAR_DEADLINE_TOTAL: &str = "rtdb_erasure_pass_failed_near_deadline_total";
/// Dropped databases whose disposal was still unfinished within the margin of their drop's legal deadline.
pub const DROP_UNREADABLE_LATE_TOTAL: &str = "rtdb_erasure_drop_unreadable_late_total";
/// Segments of a suspended database still unread, so still undropped, within the margin of an open erase's deadline.
pub const SUSPENDED_SEGMENT_UNREAD_TOTAL: &str = "rtdb_erasure_suspended_segment_unread_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 10] = [
    (PUNCTURE_LATE_TOTAL, crate::errors::ERASURE_INCIDENT),
    (PUNCTURE_UNJUDGED_TOTAL, crate::errors::ERASURE_INCIDENT),
    (REACHED_PAST_DEADLINE_TOTAL, crate::errors::ERASURE_INCIDENT),
    (LOST_PAGE_TOTAL, crate::errors::ERASURE_INCIDENT),
    (UNSEALED_TOTAL, crate::errors::ERASURE_INCIDENT),
    (ISSUER_UNRESOLVED_TOTAL, crate::errors::ERASURE_INCIDENT),
    (PASS_CONTENDED_TOTAL, crate::errors::ERASURE_INCIDENT),
    (PASS_FAILED_NEAR_DEADLINE_TOTAL, crate::errors::ERASURE_INCIDENT),
    (DROP_UNREADABLE_LATE_TOTAL, crate::errors::ERASURE_INCIDENT),
    (SUSPENDED_SEGMENT_UNREAD_TOTAL, crate::errors::ERASURE_INCIDENT),
];

pub(crate) fn record(
    sink: &dyn rtdb_observe::IncidentSink, metric: &'static str, database: Option<uuid::Uuid>, detail: String,
) {
    let mut incident = rtdb_observe::Incident::new(metric, crate::errors::ERASURE_INCIDENT.name, detail);
    incident.database = database.map(|database| database.to_string());
    sink.record(incident);
}
