//! Operational incident metrics emitted by erasure.

use rtdb_reclaim::IncidentKind;

pub(crate) fn record(
    sink: &dyn rtdb_observe::IncidentSink, kind: IncidentKind, database: Option<uuid::Uuid>, detail: String,
) {
    let mut incident = rtdb_observe::Incident::new(kind.metric(), rtdb_reclaim::physical::ERASURE_INCIDENT.name, detail);
    incident.database = database.map(|database| database.to_string());
    sink.record(incident);
}
