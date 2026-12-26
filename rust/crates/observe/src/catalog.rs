use async_trait::async_trait;
use rtdb_value::error::Result;
use std::collections::BTreeMap;
use std::sync::Arc;

struct CatalogAllocation<T> { rows: Vec<T>, _lease: Arc<dyn Send + Sync> }

pub struct CatalogRows<T>(Arc<CatalogAllocation<T>>);
impl<T> Clone for CatalogRows<T> { fn clone(&self) -> Self { Self(Arc::clone(&self.0)) } }
impl<T> CatalogRows<T> {
    /// The lease must retain the allocation charge for every row and its owned payloads.
    pub fn new(rows: Vec<T>, lease: Arc<dyn Send + Sync>) -> Self { Self(Arc::new(CatalogAllocation { rows, _lease: lease })) }
    pub fn rows(&self) -> &[T] { &self.0.rows }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogMetricUnit { Bytes, Seconds }

#[derive(Clone, Debug, PartialEq)]
pub enum CatalogMetric {
    /// Percentiles are nanoseconds at p75, p85, p95, p98, p99 and p999, in that order.
    /// Lifetime counts in disjoint buckets ending at TIMER_BOUNDS_NS, then overflow, independent of step rollover.
    Timer { cumulative_buckets: [u64; CatalogMetric::TIMER_BOUNDS_NS.len() + 1], name: String, tags: BTreeMap<String, String>, count: i64, total_ns: f64, percentiles_ns: [f64; 6], mean_ns: Option<i64>, max_ns: Option<i64>, p75_ns: Option<i64>, p95_ns: Option<i64>, p99_ns: Option<i64>, p999_ns: Option<i64> },
    /// Values use the meter's native unit; percentiles are p50, p95 and p99, in that order.
    DistributionSummary { name: String, tags: BTreeMap<String, String>, unit: Option<CatalogMetricUnit>, count: i64, total: f64, maximum: f64, percentiles: [f64; 3] },
    Gauge { name: String, tags: BTreeMap<String, String>, unit: Option<CatalogMetricUnit>, value: f64 },
    Counter { name: String, tags: BTreeMap<String, String>, count: f64 },
}
impl CatalogMetric {
    /// Inclusive upper bounds for timer observations, in nanoseconds.
    pub const TIMER_BOUNDS_NS: [u64; 18] = [
        10_000, 50_000, 100_000, 500_000, 1_000_000, 5_000_000, 10_000_000, 25_000_000,
        50_000_000, 100_000_000, 250_000_000, 500_000_000, 1_000_000_000, 2_500_000_000,
        5_000_000_000, 10_000_000_000, 30_000_000_000, 60_000_000_000,
    ];

    pub fn name(&self) -> &str { match self { Self::Timer { name, .. } | Self::DistributionSummary { name, .. } | Self::Gauge { name, .. } | Self::Counter { name, .. } => name } }
    pub fn tags(&self) -> &BTreeMap<String, String> { match self { Self::Timer { tags, .. } | Self::DistributionSummary { tags, .. } | Self::Gauge { tags, .. } | Self::Counter { tags, .. } => tags } }

    /// The nonempty database tag identifies a database series.
    pub fn database_tag(&self) -> Option<&str> {
        crate::observe_step::nonempty_database_tag(self.tags().get("database").map(String::as_str))
    }
}

/// Captures one coherent telemetry observation, retaining its allocation ownership.
#[async_trait]
pub trait CatalogMetrics: Send + Sync {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>>;
    /// Performs caller-owned live sampling; dropping this future cancels any in-flight provider I/O.
    async fn sample(&self) -> Result<CatalogRows<CatalogMetric>> { self.metrics() }
    /// Advances owned sixty-second accumulators; one exporter owner calls the final rollover once at shutdown.
    fn roll_step(&self, _now_ms: i64, _closing: bool) {}
    /// Returns the preceding completed step while sampling live gauges on the caller's task.
    /// Providers with cumulative meters implement their own rollover; the default accepts gauges only.
    async fn sample_step(&self) -> Result<CatalogRows<CatalogMetric>> {
        let rows = self.sample().await?;
        let any_non_gauge = rows.rows().iter().any(|row| !matches!(row, CatalogMetric::Gauge { .. }));
        if !crate::observe_step::sample_step_allows(any_non_gauge) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::MISSING_STEP_PROVIDER, "Cumulative metric provider has no step accumulation implementation"));
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_series_keeps_the_whole_nonempty_label() {
        let counter = |label: &str, value: &str| CatalogMetric::Counter {
            name: "rtdb.test.count".to_owned(),
            tags: BTreeMap::from([(label.to_owned(), value.to_owned())]),
            count: 1.0,
        };
        assert_eq!(counter("family", "sales").database_tag(), None);
        assert_eq!(counter("database", "").database_tag(), None);
        assert_eq!(counter("database", " Équipe ").database_tag(), Some(" Équipe "));
    }
}
