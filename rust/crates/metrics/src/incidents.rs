use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use rtdb_budget::memory::MemoryReservation;
use rtdb_observe::{Incident, IncidentSink};
use rtdb_value::error::{Code, Result};

use crate::{MetricRegistration, MetricScope, ObservedSeries, Registry, overflow};

struct Series {
    kind: &'static str,
    code: &'static str,
    total: AtomicU64,
}

struct RegisteredIncidents {
    series: Arc<[Series]>,
    _registration: MetricRegistration,
    _reservation: Arc<MemoryReservation>,
}

impl IncidentSink for RegisteredIncidents {
    fn record(&self, incident: Incident) {
        if let Some(series) = self.series.iter().find(|series| {
            (series.kind, series.code) == (incident.kind, incident.code)
        }) {
            series.total.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl Registry {
    /// Registers the incident series a root supplies before its components start.
    /// The returned sink retains the registration and records without allocating metric labels.
    pub fn register_incidents(
        &self, keys: impl IntoIterator<Item = (&'static str, Code)>,
    ) -> Result<Arc<dyn IncidentSink>> {
        let keys: BTreeSet<_> = keys.into_iter().map(|(kind, code)| (kind, code.name)).collect();
        let reservation = self.memory().reserve(
            keys.len().checked_mul(std::mem::size_of::<Series>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(overflow)?,
        )?;
        let series: Arc<[Series]> = keys.into_iter().map(|(kind, code)| {
            Series { kind, code, total: AtomicU64::new(0) }
        }).collect::<Vec<_>>().into();
        let observed = series.iter().map(|series| ObservedSeries {
            name: series.kind,
            tags: BTreeMap::from([("code".into(), series.code.into())]),
        }).collect();
        let totals = Arc::clone(&series);
        let registration = self.register_observed_counters(
            observed,
            Arc::new(move || totals.iter().map(|series| series.total.load(Ordering::Relaxed)).collect()),
            MetricScope::Process,
        )?;
        Ok(Arc::new(RegisteredIncidents { series, _registration: registration, _reservation: reservation }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_observe::{CatalogMetric, CatalogMetrics};
    use rtdb_value::error::{FaultKind, Kind};

    #[test]
    fn incidents_export_separate_totals_by_kind_and_anomaly_code() {
        let memory = MemoryBudget::new(1 << 22);
        let registry = Registry::new("node", memory, rtdb_effects::system::monotonic()).unwrap();
        let kind = "rtdb_test_incident_total";
        let first = Code::new("rtdb.test/incident-first", Kind::Fault(FaultKind::Internal));
        let second = Code::new("rtdb.test/incident-second", Kind::Fault(FaultKind::Internal));
        let sink = registry.register_incidents([(kind, first.clone()), (kind, second.clone())]).unwrap();
        for code in [&first, &second, &first] {
            sink.record(Incident::new(kind, code.name, "test incident"));
        }
        let rows = registry.metrics().unwrap();
        let counts: BTreeMap<_, _> = rows.rows().iter().filter_map(|row| match row {
            CatalogMetric::Counter { name, tags, count } if name == kind => {
                Some((tags.get("code").unwrap().as_str(), *count))
            }
            _ => None,
        }).collect();
        assert_eq!(counts, BTreeMap::from([(first.name, 2.0), (second.name, 1.0)]));
    }
}
