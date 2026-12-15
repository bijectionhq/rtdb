//! Aggregates only numeric commit fields. One bounded summary per static field, independent of run length.
use std::{collections::BTreeMap, sync::{Arc, Mutex, OnceLock}};
use tracing::{Event, Metadata, Subscriber, field::{Field, Visit}, span};

#[derive(Default)]
struct Summary {
    count: u64,
    sum: f64,
    max: f64,
}

#[derive(Default)]
struct Fields(BTreeMap<&'static str, Summary>);

struct Observation<'a> {
    fields: &'a mut Fields,
    landed: bool,
}

impl Visit for Observation<'_> {
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
    fn record_u64(&mut self, field: &Field, value: u64) { self.record_f64(field, value as f64); }
    fn record_f64(&mut self, field: &Field, value: f64) {
        if !field.name().ends_with("_us") && !field.name().starts_with("decide_us_")
            && !matches!(field.name(), "group_size" | "batches_in_flight" | "pipeline_depth" | "resident_tables" | "drained_batch_size") { return; }
        if matches!(field.name(), "group_size" | "batches_in_flight" | "pipeline_depth") && !self.landed { return; }
        let summary = self.fields.0.entry(field.name()).or_default();
        summary.count += 1;
        summary.sum += value;
        summary.max = summary.max.max(value);
    }
}

#[derive(Clone, Default)]
pub(super) struct CommitMetrics(Arc<Mutex<Fields>>);

impl Subscriber for CommitMetrics {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.is_event() && matches!(metadata.target(), "rtdb::session::commit" | "rtdb::writer::commit" | "rtdb::writer::burst")
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id { unreachable!() }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        if !self.enabled(event.metadata()) { return; }
        // Only a landed group counts towards observed group size and flight depth.
        let landed = event.metadata().fields().field("send_to_land_us").is_some();
        event.record(&mut Observation { fields: &mut self.0.lock().unwrap(), landed });
    }
}

impl CommitMetrics {
    pub(super) fn take(&self) -> serde_json::Value {
        let fields = std::mem::take(&mut *self.0.lock().unwrap());
        let mut result = serde_json::Map::new();
        for (name, s) in fields.0 {
            result.insert(name.to_owned(), serde_json::json!({
                "count": s.count, "sum": s.sum, "max": s.max, "mean": s.sum / s.count as f64,
            }));
        }
        serde_json::Value::Object(result)
    }

    /// The ignored profile runs alone in its test process. All runtime workers report to the same subscriber.
    pub(super) fn profile() -> Option<&'static Self> {
        static METRICS: OnceLock<CommitMetrics> = OnceLock::new();
        std::env::var_os("RTDB_PROFILE_PHASES")?;
        let metrics = METRICS.get_or_init(|| {
            let metrics = Self::default();
            tracing::subscriber::set_global_default(metrics.clone()).unwrap();
            metrics
        });
        metrics.take();
        Some(metrics)
    }
}
