#[path = "points_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod points_step;

use std::collections::BTreeMap;
use std::sync::Arc;
use rtdb_budget::credit::{Credit, FundedVec, try_push};
use rtdb_budget::memory::MemoryBudget;
use rtdb_observe::CatalogMetric;
use rtdb_value::error::{Anomaly, Result};

pub(super) use points_step::Unit;
#[cfg(feature = "cloudwatch")]
pub(super) use points_step::standard_unit;
impl Unit {
    fn from_catalog(unit: Option<rtdb_observe::CatalogMetricUnit>) -> Self { match unit { None => Self::None, Some(rtdb_observe::CatalogMetricUnit::Bytes) => Self::Bytes, Some(rtdb_observe::CatalogMetricUnit::Seconds) => Self::Seconds } }
}
pub(super) struct Point { pub name: String, pub tags: BTreeMap<String, String>, pub value: f64, pub unit: Unit }
pub(super) struct Points { pub values: FundedVec<Point>, pub _credit: Credit }

impl Points {
    pub fn new(metrics: &[CatalogMetric], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let credit = Credit::new(memory);
        let mut values: FundedVec<Point> = FundedVec::new_in(credit.allocator());
        for metric in metrics {
            Metric { metric, credit: &credit, values: &mut values }.points()?;
        }
        Ok(Self { values, _credit: credit })
    }
}

/// One metric whose points are being added.
struct Metric<'a> { metric: &'a CatalogMetric, credit: &'a Credit, values: &'a mut FundedVec<Point> }

impl Metric<'_> {
    fn points(&mut self) -> Result<()> {
        let metric = self.metric;
        match metric {
            CatalogMetric::Gauge { value, unit, .. } => self.add(".value", *value, Unit::from_catalog(*unit), None),
            CatalogMetric::Counter { count, .. } => self.add(".count", *count, Unit::Count, None),
            CatalogMetric::Timer { count, total_ns, max_ns, percentiles_ns, .. } => {
                let maximum = points_step::timer_maximum(*max_ns) as f64;
                self.summary(*count, milliseconds(*total_ns), milliseconds(maximum), Unit::Milliseconds)?;
                self.percentiles(["0.75", "0.85", "0.95", "0.98", "0.99", "0.999"], percentiles_ns.map(milliseconds), Unit::Milliseconds)
            }
            CatalogMetric::DistributionSummary { count, total, maximum, percentiles, unit, .. } => {
                let unit = Unit::from_catalog(*unit);
                self.summary(*count, *total, *maximum, unit)?;
                self.percentiles(["0.5", "0.95", "0.99"], *percentiles, unit)
            }
        }
    }

    fn summary(&mut self, count: i64, total: f64, maximum: f64, unit: Unit) -> Result<()> {
        self.add(".sum", total, unit, None)?;
        self.add(".count", count as f64, Unit::Count, None)?;
        if points_step::shows_extremes(count) {
            self.add(".avg", total / count as f64, unit, None)?;
            self.add(".max", maximum, unit, None)?;
        }
        Ok(())
    }

    fn percentiles<const N: usize>(&mut self, names: [&str; N], values: [f64; N], unit: Unit) -> Result<()> {
        for (phi, value) in names.into_iter().zip(values) {
            self.add(".percentile.value", value, unit, Some(phi))?;
        }
        Ok(())
    }

    fn add(&mut self, suffix: &str, value: f64, unit: Unit, phi: Option<&str>) -> Result<()> {
        if points_step::is_no_number(value.to_bits()) { return Ok(()); }
        self.credit.charge(self.bytes(suffix, phi).ok_or_else(size_error)?)?;
        let name = format!("{}{suffix}", self.metric.name());
        let tags = self.dimensions(phi);
        try_push(self.values, Point { name, tags, value: cloudwatch_value(value), unit })
    }

    /// What a point is charged before it is made, unless a `usize` does not hold that.
    fn bytes(&self, suffix: &str, phi: Option<&str>) -> Option<usize> {
        let named = points_step::named_bytes(self.metric.name().len(), suffix.len())?;
        let phi = phi.map(|phi| ("phi".len(), phi.len()));
        self.metric.tags().iter()
            .map(|(key, value)| (key.len(), value.len()))
            .chain(phi)
            .try_fold(named, |bytes, (key, value)| points_step::tagged_bytes(bytes, key, value))
    }

    fn dimensions(&self, phi: Option<&str>) -> BTreeMap<String, String> {
        let mut tags = self.metric.tags().clone();
        if let Some(phi) = phi { tags.insert("phi".into(), phi.into()); }
        let mut taken = 0;
        tags.into_iter()
            .filter(|(_, value)| {
                let takes = points_step::takes_tag(value.chars().all(java_whitespace), taken);
                taken += usize::from(takes);
                takes
            })
            .map(|(key, value)| (truncate_utf16(&key, 255), truncate_utf16(&value, 1024)))
            .collect()
    }
}

/// The least and the greatest size of a CloudWatch value beside zero.
const LOWEST: f64 = 8.515920e-109;
const HIGHEST: f64 = 1.174271e108;

fn milliseconds(nanoseconds: f64) -> f64 { nanoseconds / 1_000_000.0 }
fn cloudwatch_value(value: f64) -> f64 { f64::from_bits(points_step::clamped_bits(value.to_bits(), LOWEST.to_bits(), HIGHEST.to_bits())) }
fn java_whitespace(character: char) -> bool { points_step::java_white(u32::from(character), character.is_whitespace()) }
fn truncate_utf16(value: &str, units: usize) -> String {
    let mut left = Some(units);
    value.chars().take_while(|character| {
        left = left.and_then(|left| points_step::units_after(left, character.len_utf16()));
        left.is_some()
    }).collect()
}
fn size_error() -> Anomaly { Anomaly::from_code(crate::errors::EXPORT_SIZE, "Metric export allocation size overflow") }

#[cfg(test)]
mod tests {
    use super::*;
    fn timer(count: i64) -> CatalogMetric { CatalogMetric::Timer { cumulative_buckets: Default::default(), name: "query.timer".into(), tags: BTreeMap::from([("node-id".into(), "n".into())]), count, total_ns: 6_000_000.0, percentiles_ns: [1_000_000.0; 6], mean_ns: Some(3_000_000), max_ns: Some(4_000_000), p75_ns: None, p95_ns: None, p99_ns: None, p999_ns: None } }
    #[test]
    fn cloudwatch_preserves_declared_gauge_and_summary_units() {
        let memory = MemoryBudget::new(1 << 22);
        let rows = Points::new(&[
            CatalogMetric::Gauge { name: "allocated".into(), tags: BTreeMap::new(), unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value: 42.0 },
            CatalogMetric::DistributionSummary { name: "lag".into(), tags: BTreeMap::new(), unit: Some(rtdb_observe::CatalogMetricUnit::Seconds), count: 1, total: 0.5, maximum: 0.5, percentiles: [0.5; 3] },
        ], &memory).unwrap();
        assert_eq!(rows.values[0].unit, Unit::Bytes);
        assert!(rows.values.iter().filter(|point| point.name.starts_with("lag") && point.name != "lag.count").all(|point| point.unit == Unit::Seconds));
    }
    #[test]
    fn cloudwatch_meter_registry_timer_suffixes_units_and_percentile_tags() {
        let memory = MemoryBudget::new(1 << 20);
        let rows = Points::new(&[timer(2)], &memory).unwrap();
        assert_eq!(rows.values.len(), 10);
        assert_eq!(rows.values.iter().find(|point| point.name == "query.timer.sum").unwrap().value, 6.0);
        assert_eq!(rows.values.iter().find(|point| point.name == "query.timer.avg").unwrap().unit, Unit::Milliseconds);
        assert_eq!(rows.values.iter().filter(|point| point.name == "query.timer.percentile.value" && point.tags.contains_key("phi")).count(), 6);
        assert_eq!(Points::new(&[timer(0)], &memory).unwrap().values.len(), 8);
        drop(rows); assert_eq!(memory.used_bytes(), 0);
    }
    #[test]
    fn cloudwatch_clamps_infinity_drops_nan_and_limits_nonblank_dimensions() {
        let memory = MemoryBudget::new(1 << 22);
        let tags = (0..40).map(|index| (format!("tag{index:02}"), if index == 0 { " ".into() } else { "v".into() })).collect();
        let rows = Points::new(&[CatalogMetric::Gauge { name: "x".into(), tags, unit: None, value: f64::INFINITY }, CatalogMetric::Gauge { name: "nan".into(), tags: BTreeMap::new(), unit: None, value: f64::NAN }], &memory).unwrap();
        assert_eq!(rows.values.len(), 1); assert_eq!(rows.values[0].value, 1.174271e108); assert_eq!(rows.values[0].tags.len(), 30);
        assert_eq!(truncate_utf16("a😀b", 3), "a😀");
    }

    #[test]
    fn metric_points_refuse_when_budget_is_too_small_and_release_on_drop() {
        let tiny = MemoryBudget::new(8);
        let error = Points::new(&[timer(2)], &tiny).err().unwrap();
        assert_eq!(error.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
        assert_eq!(tiny.used_bytes(), 0);
    }
}
