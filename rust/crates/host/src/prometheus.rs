use std::fmt::Write;
use std::sync::Arc;

use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_observe::CatalogMetric;
use rtdb_value::error::{Anomaly, Result};

const SECONDARY_REPAIR_STUCK_TOTAL: &str = "keyhome_secondary_repair_stuck_total";

#[cfg(any(feature = "multi", test))]
pub(crate) fn register_key_home(
    metrics: &rtdb_metrics::Registry, home: Arc<keyhome::KeyHome>,
) -> Result<rtdb_metrics::MetricRegistration> {
    metrics.register_observed_counters(
        vec![rtdb_metrics::ObservedSeries { name: SECONDARY_REPAIR_STUCK_TOTAL, tags: Default::default() }],
        Arc::new(move || vec![home.stuck_secondary_repairs()]),
        rtdb_metrics::MetricScope::Process,
    )
}

struct ReservedText { value: String, _reservation: Arc<MemoryReservation>, limit: usize }
impl ReservedText {
    fn new(limit: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(limit.checked_mul(2).and_then(|bytes| bytes.checked_add(128)).ok_or_else(overflow)?)?;
        Ok(Self { value: String::with_capacity(limit), _reservation: reservation, limit })
    }
}
impl Write for ReservedText {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        if self.value.len().checked_add(text.len()).is_none_or(|length| length > self.limit) { return Err(std::fmt::Error); }
        self.value.push_str(text);
        Ok(())
    }
}
impl AsRef<[u8]> for ReservedText { fn as_ref(&self) -> &[u8] { self.value.as_bytes() } }

/// Returns Prometheus 0.0.4 text whose bytes retain the rendering reservation.
/// Timer observations are exported in seconds; catalog observations remain nanoseconds.
/// Each family is written once, under its `# HELP` and `# TYPE` lines, with every series of that family after them.
pub fn render<'a>(metrics: impl IntoIterator<Item = &'a CatalogMetric, IntoIter: Clone>, memory: &Arc<MemoryBudget>) -> Result<Bytes> {
    let metrics = metrics.into_iter();
    let bound = metrics.clone().try_fold(1024usize, |bytes, metric| {
        let labels = metric.tags().iter().try_fold(metric.name().len(), |bytes, (key, value)| bytes.checked_add(key.len()).and_then(|bytes| bytes.checked_add(value.len())).ok_or_else(overflow))?;
        bytes.checked_add(labels.checked_mul(64).ok_or_else(overflow)?).and_then(|bytes| bytes.checked_add(8192)).ok_or_else(overflow)
    })?;
    let mut output = ReservedText::new(bound, memory)?;
    for family in families(metrics) {
        writeln!(&mut output, "# HELP {} {}\n# TYPE {} {}", family.name, family.help, family.name, family.kind.as_str()).map_err(|_| overflow())?;
        for (metric, part) in family.members { write_series(&mut output, &family.name, metric, part).map_err(|_| overflow())?; }
    }
    Ok(Bytes::from_owner(output))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind { Gauge, Counter, Summary }
impl Kind { fn as_str(self) -> &'static str { match self { Self::Gauge => "gauge", Self::Counter => "counter", Self::Summary => "summary" } } }
/// Micrometer exports a timer or distribution summary's maximum as its own `_max` gauge family.
#[derive(Clone, Copy)]
enum Part { Whole, Maximum }
struct Family<'a> { name: String, kind: Kind, help: &'static str, members: Vec<(&'a CatalogMetric, Part)> }

fn families<'a>(metrics: impl Iterator<Item = &'a CatalogMetric>) -> Vec<Family<'a>> {
    let mut families = Families::default();
    for metric in metrics {
        let name = base_name(metric);
        match metric {
            CatalogMetric::Gauge { .. } => families.add(name, Kind::Gauge, metric, Part::Whole),
            CatalogMetric::Counter { .. } => families.add(format!("{}_total", name.strip_suffix("_total").unwrap_or(&name)), Kind::Counter, metric, Part::Whole),
            CatalogMetric::Timer { .. } => {
                families.add(format!("{name}_seconds"), Kind::Summary, metric, Part::Whole);
                families.add(format!("{name}_seconds_max"), Kind::Gauge, metric, Part::Maximum);
            }
            CatalogMetric::DistributionSummary { .. } => {
                let maximum = format!("{name}_max");
                families.add(name, Kind::Summary, metric, Part::Whole);
                families.add(maximum, Kind::Gauge, metric, Part::Maximum);
            }
        }
    }
    families.families
}

/// Families in the order of their first series.
#[derive(Default)]
struct Families<'a> { families: Vec<Family<'a>>, index: std::collections::BTreeMap<(String, &'static str), usize> }
impl<'a> Families<'a> {
    fn add(&mut self, name: String, kind: Kind, metric: &'a CatalogMetric, part: Part) {
        match self.index.get(&(name.clone(), kind.as_str())) {
            Some(&position) => self.families[position].members.push((metric, part)),
            None => {
                self.index.insert((name.clone(), kind.as_str()), self.families.len());
                self.families.push(Family { name, kind, help: metric_help(metric.name()), members: vec![(metric, part)] });
            }
        }
    }
}

fn metric_help(name: &str) -> &'static str {
    match name {
        SECONDARY_REPAIR_STUCK_TOTAL => "Repairs of a corrupt secondary key-home copy refused, each awaiting an operator",
        // Micrometer uses a single space when a meter has no description.
        _ => " ",
    }
}

fn base_name(metric: &CatalogMetric) -> String {
    let mut name = metric.name().chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == ':' { c } else { '_' }).collect::<String>();
    if let CatalogMetric::Gauge { unit: Some(unit), .. } | CatalogMetric::DistributionSummary { unit: Some(unit), .. } = metric {
        let suffix = match unit { rtdb_observe::CatalogMetricUnit::Bytes => "_bytes", rtdb_observe::CatalogMetricUnit::Seconds => "_seconds" };
        if !name.ends_with(suffix) { name.push_str(suffix); }
    }
    name
}

fn write_series(output: &mut ReservedText, family: &str, metric: &CatalogMetric, part: Part) -> std::fmt::Result {
    let tags = labels(metric.tags(), None);
    match (metric, part) {
        (CatalogMetric::Gauge { value, .. }, _) => writeln!(output, "{family}{tags} {}", number(*value)),
        (CatalogMetric::Counter { count, .. }, _) => writeln!(output, "{family}{tags} {}", number(*count)),
        (CatalogMetric::Timer { max_ns, .. }, Part::Maximum) => writeln!(output, "{family}{tags} {}", max_ns.unwrap_or(0) as f64 / 1e9),
        (CatalogMetric::Timer { count, total_ns, percentiles_ns, .. }, Part::Whole) => {
            for (quantile, value) in ["0.75", "0.85", "0.95", "0.98", "0.99", "0.999"].into_iter().zip(percentiles_ns) {
                writeln!(output, "{family}{} {}", labels(metric.tags(), Some(("quantile", quantile))), *value / 1e9)?;
            }
            writeln!(output, "{family}_count{tags} {count}")?;
            writeln!(output, "{family}_sum{tags} {}", *total_ns / 1e9)
        }
        (CatalogMetric::DistributionSummary { maximum, .. }, Part::Maximum) => writeln!(output, "{family}{tags} {}", number(*maximum)),
        (CatalogMetric::DistributionSummary { count, total, percentiles, .. }, Part::Whole) => {
            for (quantile, value) in ["0.5", "0.95", "0.99"].into_iter().zip(percentiles) {
                writeln!(output, "{family}{} {}", labels(metric.tags(), Some(("quantile", quantile))), number(*value))?;
            }
            writeln!(output, "{family}_count{tags} {count}")?;
            writeln!(output, "{family}_sum{tags} {}", number(*total))
        }
    }
}

fn labels(tags: &std::collections::BTreeMap<String, String>, extra: Option<(&str, &str)>) -> String {
    if tags.is_empty() && extra.is_none() { return String::new(); }
    let mut output = String::from("{");
    for (index, (key, value)) in tags.iter().map(|(key, value)| (key.as_str(), value.as_str())).chain(extra).enumerate() {
        if index != 0 { output.push(','); }
        for c in key.chars() { output.push(if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' }); }
        output.push_str("=\"");
        for c in value.chars() { match c { '\\' => output.push_str("\\\\"), '"' => output.push_str("\\\""), '\n' => output.push_str("\\n"), c => output.push(c) } }
        output.push('"');
    }
    output.push('}');
    output
}
fn number(value: f64) -> String { if value.is_nan() { "NaN".into() } else if value == f64::INFINITY { "+Inf".into() } else if value == f64::NEG_INFINITY { "-Inf".into() } else { value.to_string() } }
fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::RENDER_LIMIT, "Metrics output exceeds its allocation bound") }

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_observe::CatalogMetrics;

    #[test]
    fn host_registers_keyhome_secondary_repair_counter_with_prometheus_help() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(1),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let memory = MemoryBudget::new(1 << 22);
        let registry = rtdb_metrics::Registry::new("node-1", Arc::clone(&memory), Arc::clone(det.effects().monotonic())).unwrap();
        det.block_on(async {
            let home = keyhome::KeyHome::open("test",
                Arc::new(keyhome::MemoryKeyBucket::new("primary")),
                Arc::new(keyhome::MemoryKeyBucket::new("secondary")),
            ).await.unwrap();
            let _registration = register_key_home(&registry, Arc::new(home)).unwrap();
            let rows = registry.metrics().unwrap();
            let bytes = render(rows.rows(), &memory).unwrap();
            let text = std::str::from_utf8(&bytes).unwrap();
            assert!(text.contains(SECONDARY_REPAIR_STUCK_TOTAL));
            assert!(text.contains("Repairs of a corrupt secondary key-home copy refused, each awaiting an operator"));
        });
    }
}
