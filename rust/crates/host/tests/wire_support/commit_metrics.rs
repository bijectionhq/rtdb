//! Numeric commit observations only. Storage is bounded by the static fields, independent of run length.
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::{Arc, Mutex, OnceLock}};
use tracing::{Event, Metadata, Subscriber, field::{Field, Visit}, span};

#[derive(Default)]
struct Summary {
    count: u64,
    sum: f64,
    max: f64,
}

#[derive(Default)]
pub(super) struct Fields(BTreeMap<&'static str, Summary>);

impl Fields {
    fn add(&mut self, name: &'static str, value: f64) {
        let summary = self.0.entry(name).or_default();
        summary.count += 1;
        summary.sum += value;
        summary.max = summary.max.max(value);
    }

    pub(super) fn wal(&mut self, totals: rtdb_log::memory::WalSyncTotals) {
        self.add("wal_syncs", totals.syncs as f64);
        self.add("wal_sync_us", totals.elapsed_ns as f64 / 1000.0);
        self.add("wal_append_syncs", totals.append_syncs as f64);
        self.add("wal_groups", totals.groups as f64);
        self.add("wal_records", totals.records as f64);
        self.add("wal_failures", totals.failures as f64);
    }

    pub(super) fn merge(&mut self, case: &Self) {
        for (&name, sample) in &case.0 {
            let total = self.0.entry(name).or_default();
            total.count += sample.count;
            total.sum += sample.sum;
            total.max = total.max.max(sample.max);
        }
    }

    fn ratio(&self, numerator: &str, denominator: &str) -> Option<f64> {
        let divisor = self.0.get(denominator)?.sum;
        let dividend = self.0.get(numerator)?.sum;
        (divisor > 0.0).then(|| dividend / divisor)
    }

    pub(super) fn report(&self) -> Value {
        let mut fields = serde_json::Map::new();
        for (&name, s) in &self.0 {
            fields.insert(name.to_owned(), json!({
                "count": s.count, "sum": s.sum, "max": s.max, "mean": s.sum / s.count as f64,
            }));
        }
        // Depth zero means no finite limit. A mixed run has no meaningful capacity fraction.
        let occupancy = self.0.get("slot_us").zip(self.0.get("burst_us"))
            .filter(|(slots, bursts)| slots.count == bursts.count)
            .and_then(|_| self.ratio("flight_us", "slot_us"));
        json!({
            "fields": fields,
            "writer": {
                "writes_per_group": self.ratio("writes_sent", "groups_sent"),
                "mean_in_flight": self.ratio("flight_us", "burst_us"),
                "pipeline_occupancy": occupancy,
                "peak_in_flight": self.0.get("peak_in_flight").map(|s| s.max),
                "staging_fraction": self.ratio("staging_us", "burst_us"),
                "quorum_wait_fraction": self.ratio("quorum_wait_us", "burst_us"),
                "capacity_wait_fraction": self.ratio("capacity_wait_us", "burst_us"),
                "refresh_waits": self.0.get("refresh_block_us").map_or(0, |s| s.count),
                "longest_refresh_wait_us": self.0.get("refresh_block_us").map(|s| s.max),
                "longest_stage_us": self.0.get("blocked_us").map(|s| s.max),
            },
            "keeper": {
                "physical_syncs": self.0.get("wal_syncs").map(|s| s.sum),
                "append_syncs": self.0.get("wal_append_syncs").map(|s| s.sum),
                "sync_us": self.ratio("wal_sync_us", "wal_syncs"),
                "groups_per_sync": self.ratio("wal_groups", "wal_append_syncs"),
                "records_per_sync": self.ratio("wal_records", "wal_append_syncs"),
                "failures": self.0.get("wal_failures").map(|s| s.sum),
            },
        })
    }
}

enum Sample {
    Phase,
    Landing,
    Burst { duration: Option<f64>, depth: Option<f64> },
}

struct Observation<'a> {
    fields: &'a mut Fields,
    sample: Sample,
}

impl Visit for Observation<'_> {
    fn record_debug(&mut self, _: &Field, _: &dyn std::fmt::Debug) {}
    fn record_u64(&mut self, field: &Field, value: u64) { self.record_f64(field, value as f64); }
    fn record_f64(&mut self, field: &Field, value: f64) {
        let name = field.name();
        match &mut self.sample {
            Sample::Burst { duration, depth } => {
                match name {
                    "burst_us" => *duration = Some(value),
                    "pipeline_depth" => {
                        *depth = Some(value);
                        self.fields.add("burst_pipeline_depth", value);
                        return;
                    }
                    "staging_us" | "quorum_wait_us" | "capacity_wait_us" | "peak_in_flight"
                    | "blocked_us" | "groups_sent" | "writes_sent" | "flight_us" | "admitted" => {}
                    _ => return,
                }
            }
            Sample::Landing if matches!(name, "group_size" | "batches_in_flight" | "pipeline_depth") => {}
            Sample::Phase | Sample::Landing => {
                if !name.ends_with("_us") && !name.starts_with("decide_us_")
                    && !matches!(name, "resident_tables" | "drained_batch_size" | "prepared_witnesses" | "consumed_witnesses"
                        | "refresh_stamp_requests" | "receipt_refreshes" | "deferred_after_witness" | "missing_read_keys"
                        | "deferred_writes" | "retained_preparations" | "repaired_preparations" | "full_preparations"
                        | "encoded_group_bytes" | "in_flight_byte_budget" | "pending_groups" | "ready_at_seal" | "staged_at_seal"
                        | "occ_bypasses" | "side_refresh_deferred" | "publish_fast_groups"
                        | "one_rtt_groups" | "one_rtt_writes" | "one_rtt_wall_ahead_retries"
                        | "judge_fast_hits" | "encode_offloaded_frames" | "stamp_rounds" | "stamp_subscribers") { return; }
            }
        }
        self.fields.add(name, value);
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
        let metadata = event.metadata();
        let writer = metadata.target() == "rtdb::writer::burst";
        let sample = if writer && metadata.fields().field("burst_us").is_some() {
            Sample::Burst { duration: None, depth: None }
        } else if writer && metadata.fields().field("send_to_land_us").is_some() {
            Sample::Landing
        } else {
            Sample::Phase
        };
        let mut fields = self.0.lock().unwrap();
        let mut observation = Observation { fields: &mut fields, sample };
        event.record(&mut observation);
        if let Sample::Burst { duration: Some(duration), depth: Some(depth) } = observation.sample {
            if depth > 0.0 {
                fields.add("slot_us", duration * depth);
            }
        }
    }
}

impl CommitMetrics {
    pub(super) fn take(&self) -> Fields {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    /// The ignored profile runs alone in its test process. All runtime workers report to the same subscriber.
    pub(super) fn install() -> &'static Self {
        static METRICS: OnceLock<CommitMetrics> = OnceLock::new();
        let metrics = METRICS.get_or_init(|| {
            let metrics = Self::default();
            tracing::subscriber::set_global_default(metrics.clone()).unwrap();
            metrics
        });
        metrics.take();
        metrics
    }
}
