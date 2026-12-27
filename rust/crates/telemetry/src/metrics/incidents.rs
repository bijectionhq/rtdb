#[path = "incidents_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod incidents_step;
use incidents_step as step;

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, atomic::{AtomicU64, Ordering}},
};

use rtdb_budget::memory::MemoryReservation;
use rtdb_observe::{Incident, IncidentSink};
use rtdb_value::error::{Code, Result};

use rtdb_observe::registry::{MetricRegistration, MetricScope, ObservedSeries};
use crate::metrics::{Registry, overflow};

/// The counter an incident whose `(kind, code)` the root did not register is counted on, so none goes uncounted.
pub(crate) const UNREGISTERED_INCIDENT_TOTAL: &str = "rtdb_unregistered_incident_total";

struct Series {
    kind: &'static str,
    code: &'static str,
    total: AtomicU64,
}

/// The registered series, the fallback total last.
struct RegisteredIncidents {
    series: Arc<[Series]>,
    _registration: MetricRegistration,
    _reservation: Arc<MemoryReservation>,
}

impl RegisteredIncidents {
    #[allow(clippy::indexing_slicing, reason = "The registration puts the fallback last, so the list is never empty.")]
    fn counted(&self, incident: &Incident) -> &Series {
        let (registered, fallback) = self.series.split_at(step::fallback_index(self.series.len()));
        registered.iter()
            .find(|series| step::same_key(series.kind == incident.kind, series.code == incident.code))
            .unwrap_or(&fallback[0])
    }
}

impl IncidentSink for RegisteredIncidents {
    /// Counts the incident on its registered series, or on [`UNREGISTERED_INCIDENT_TOTAL`], and logs it as one structured event.
    fn record(&self, incident: Incident) {
        let series = self.counted(&incident);
        series.total.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            kind = incident.kind,
            code = incident.code,
            database = incident.database.as_deref(),
            detail = %incident.detail,
            registered = step::registered(series.kind == UNREGISTERED_INCIDENT_TOTAL),
            "incident",
        );
    }
}

impl Registry {
    /// Registers the incident series a root supplies before its components start, and the [`UNREGISTERED_INCIDENT_TOTAL`]
    /// fallback that counts every other incident.
    /// The returned sink retains the registration and records without allocating metric labels.
    pub fn register_incidents(
        &self, keys: impl IntoIterator<Item = (&'static str, Code)>,
    ) -> Result<Arc<dyn IncidentSink>> {
        let keys: BTreeSet<_> = keys.into_iter().map(|(kind, code)| (kind, code.name)).collect();
        let bytes = step::reservation(keys.len(), std::mem::size_of::<Series>()).ok_or_else(overflow)?;
        let reservation = self.memory().reserve(bytes)?;
        let fallback = Series { kind: UNREGISTERED_INCIDENT_TOTAL, code: "", total: AtomicU64::new(0) };
        let series: Arc<[Series]> = keys.into_iter().map(|(kind, code)| {
            Series { kind, code, total: AtomicU64::new(0) }
        }).chain([fallback]).collect::<Vec<_>>().into();
        let observed = series.iter().map(|series| ObservedSeries {
            name: series.kind,
            tags: match step::code_tag(series.kind == UNREGISTERED_INCIDENT_TOTAL, series.code) {
                Some(code) => BTreeMap::from([("code".into(), code.into())]),
                None => BTreeMap::new(),
            },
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
    use std::sync::Mutex;
    use tracing::field::{Field, Visit};

    fn registry() -> Arc<Registry> {
        Registry::new("node", MemoryBudget::new(1 << 22), rtdb_effects::system::monotonic()).unwrap()
    }

    fn counters(registry: &Registry, name: &str) -> BTreeMap<String, f64> {
        registry.metrics().unwrap().rows().iter().filter_map(|row| match row {
            CatalogMetric::Counter { name: row_name, tags, count } if row_name == name => {
                Some((tags.get("code").cloned().unwrap_or_default(), *count))
            }
            _ => None,
        }).collect()
    }

    #[test]
    fn incidents_export_separate_totals_by_kind_and_anomaly_code() {
        let registry = registry();
        let kind = "rtdb_test_incident_total";
        let first = Code::new("rtdb.test/incident-first", Kind::Fault(FaultKind::Internal));
        let second = Code::new("rtdb.test/incident-second", Kind::Fault(FaultKind::Internal));
        let sink = registry.register_incidents([(kind, first.clone()), (kind, second.clone())]).unwrap();
        for code in [&first, &second, &first] {
            sink.record(Incident::new(kind, code.name, "test incident"));
        }
        assert_eq!(counters(&registry, kind), BTreeMap::from([(first.name.into(), 2.0), (second.name.into(), 1.0)]));
        assert_eq!(counters(&registry, UNREGISTERED_INCIDENT_TOTAL), BTreeMap::from([(String::new(), 0.0)]));
    }

    #[test]
    fn an_unregistered_incident_is_counted_on_the_fallback_total() {
        let registry = registry();
        let kind = "rtdb_test_incident_total";
        let registered = Code::new("rtdb.test/incident-registered", Kind::Fault(FaultKind::Internal));
        let sink = registry.register_incidents([(kind, registered.clone())]).unwrap();
        sink.record(Incident::new(kind, "rtdb.test/incident-unregistered", "other code"));
        sink.record(Incident::new("rtdb_test_other_total", registered.name, "other kind"));
        assert_eq!(counters(&registry, kind), BTreeMap::from([(registered.name.into(), 0.0)]));
        assert_eq!(counters(&registry, UNREGISTERED_INCIDENT_TOTAL), BTreeMap::from([(String::new(), 2.0)]));
    }

    #[derive(Default)]
    struct Events(Mutex<Vec<(tracing::Level, BTreeMap<String, String>)>>);
    struct Fields<'a>(&'a mut BTreeMap<String, String>);
    impl Visit for Fields<'_> {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) { self.0.insert(field.name().into(), format!("{value:?}")); }
        fn record_str(&mut self, field: &Field, value: &str) { self.0.insert(field.name().into(), value.into()); }
    }
    impl tracing::Subscriber for Events {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool { true }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id { tracing::span::Id::from_u64(1) }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let mut fields = BTreeMap::new();
            event.record(&mut Fields(&mut fields));
            self.0.lock().unwrap().push((*event.metadata().level(), fields));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    #[test]
    fn every_incident_is_logged_as_one_structured_warning() {
        let registry = registry();
        let kind = "rtdb_test_incident_total";
        let registered = Code::new("rtdb.test/incident-logged", Kind::Fault(FaultKind::Internal));
        let sink = registry.register_incidents([(kind, registered.clone())]).unwrap();
        let events = Arc::new(Events::default());
        tracing::subscriber::with_default(Arc::clone(&events), || {
            sink.record(Incident::new(kind, registered.name, "quorum unreachable").with_database("db1"));
            sink.record(Incident::new(kind, "rtdb.test/incident-unlisted", "no database"));
        });
        let events = events.0.lock().unwrap();
        let [(first_level, first), (second_level, second)] = events.as_slice() else { panic!("two events: {events:?}") };
        assert_eq!((*first_level, *second_level), (tracing::Level::WARN, tracing::Level::WARN));
        assert_eq!(first["kind"], kind);
        assert_eq!(first["code"], registered.name);
        assert_eq!(first["database"], "db1");
        assert_eq!(first["detail"], "quorum unreachable");
        assert_eq!(first["registered"], "true");
        assert_eq!(second["code"], "rtdb.test/incident-unlisted");
        assert!(!second.contains_key("database"));
        assert_eq!(second["detail"], "no database");
        assert_eq!(second["registered"], "false");
    }
}
