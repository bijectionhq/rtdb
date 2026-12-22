//! One cumulative stream per configured destination. No work or backlog on instrument callers.
mod wire;

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use prost::Message;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_observe::{CatalogMetric, CatalogMetricUnit, CatalogMetrics};
use rtdb_outbound::binding::Otlp;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{Process, invalid};
use crate::metrics::{
    MetricRegistration, MetricScope, ObservedSeries, Registry, overflow,
    trace::{OtlpInstrumentationScope, OtlpResource, nanos, string_attribute},
};
use crate::otlp::Payload;
use wire::*;

const BATCH_POINTS: usize = 256;

#[derive(Default)]
struct Stats {
    exported: AtomicU64,
    failed: AtomicU64,
    errors: AtomicU64,
}

impl Stats {
    fn register(self: &Arc<Self>, registry: &Registry, index: usize) -> Result<MetricRegistration> {
        let series = [
            "rtdb.metrics.otlp.exported",
            "rtdb.metrics.otlp.failed",
            "rtdb.metrics.otlp.errors",
        ]
        .map(|name| ObservedSeries {
            name,
            tags: BTreeMap::from([("module".into(), index.to_string())]),
        });
        let stats = self.clone();
        registry.register_observed_counters(
            series.into(),
            Arc::new(move || {
                vec![
                    stats.exported.load(Ordering::Relaxed),
                    stats.failed.load(Ordering::Relaxed),
                    stats.errors.load(Ordering::Relaxed),
                ]
            }),
            MetricScope::Process,
        )
    }
}

pub(super) struct Publisher {
    export: Otlp,
    interval: Duration,
    resource: OtlpResource,
    start: u64,
    stats: Arc<Stats>,
    memory: Arc<MemoryBudget>,
    _registration: MetricRegistration,
    _reservation: Arc<MemoryReservation>,
}

impl Publisher {
    pub(super) fn new(
        export: Otlp,
        interval: Duration,
        process: &Process,
        registry: &Registry,
        index: usize,
        start: u64,
        reservation: Arc<MemoryReservation>,
    ) -> Result<Self> {
        let stats = Arc::new(Stats::default());
        let registration = stats.register(registry, index)?;
        let resource = OtlpResource {
            attributes: [
                ("service.name", "rtdb"),
                ("service.instance.id", process.instance.as_str()),
                ("rtdb.node.id", registry.node_id()),
                ("rtdb.role", process.role.name()),
                ("rtdb.cell", process.cell.as_str()),
                ("rtdb.pool", process.pool.as_str()),
            ]
            .map(|(key, value)| string_attribute(key, value))
            .into(),
        };
        Ok(Self {
            export,
            interval,
            resource,
            start,
            stats,
            memory: registry.memory().clone(),
            _registration: registration,
            _reservation: reservation,
        })
    }

    pub(super) async fn run(
        self,
        metrics: Arc<dyn CatalogMetrics>,
        clock: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
        stop: CancellationToken,
    ) {
        loop {
            let next = clock.now().saturating_add(self.interval);
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                result = self.publish(metrics.as_ref(), clock.as_ref(), wall.as_ref()) => {
                    if let Err(error) = result {
                        self.stats.errors.fetch_add(1, Ordering::Relaxed);
                        tracing::warn!(code = %error.code.name, "OTLP metric export failed");
                    }
                }
            }
            // Skip missed ticks. A slow destination never queues snapshots.
            let now = clock.now();
            let next = if next <= now {
                now.saturating_add(self.interval)
            } else {
                next
            };
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                _ = clock.sleep_until(next) => (),
            }
        }
    }

    async fn publish(
        &self,
        metrics: &dyn CatalogMetrics,
        clock: &dyn Monotonic,
        wall: &dyn WallClock,
    ) -> Result<()> {
        let deadline = clock.now().saturating_add(Duration::from_secs(10));
        let rows = tokio::select! {
            biased;
            _ = clock.sleep_until(deadline) => return Err(invalid("OTLP metric sampling deadline expired")),
            sample = metrics.sample() => sample?,
        };
        let time = nanos(wall.now());
        let mut remaining = rows.rows().len() as u64;
        for batch in rows.rows().chunks(BATCH_POINTS) {
            let send = async {
                let payload = encode(batch, &self.resource, self.start, time, &self.memory)?;
                crate::otlp::send(
                    &self.export,
                    &self.memory,
                    clock,
                    payload.into_bytes(),
                    invalid,
                    decode,
                )
                .await
            };
            let result = tokio::select! {
                biased;
                _ = clock.sleep_until(deadline) => Err(invalid("OTLP metric publication deadline expired")),
                result = send => result,
            };
            let count = batch.len() as u64;
            match result {
                Ok(rejected) => {
                    let rejected = rejected.min(count);
                    self.stats
                        .exported
                        .fetch_add(count - rejected, Ordering::Relaxed);
                    self.stats.failed.fetch_add(rejected, Ordering::Relaxed);
                    remaining -= count;
                }
                Err(error) => {
                    self.stats.failed.fetch_add(remaining, Ordering::Relaxed);
                    return Err(error);
                }
            }
        }
        Ok(())
    }
}

fn decode(body: &[u8]) -> Result<u64> {
    let response = OtlpExportMetricsResponse::decode(body)
        .map_err(|_| invalid("OTLP metrics endpoint returned invalid protobuf"))?;
    let Some(partial) = response.partial_success else {
        return Ok(0);
    };
    if !partial.error_message.is_empty() {
        tracing::warn!("OTLP metrics response: {}", partial.error_message);
    }
    u64::try_from(partial.rejected_data_points)
        .map_err(|_| invalid("Negative OTLP rejection count"))
}

fn unit_name(unit: Option<CatalogMetricUnit>) -> &'static str {
    match unit {
        Some(CatalogMetricUnit::Bytes) => "By",
        Some(CatalogMetricUnit::Seconds) => "s",
        None => "",
    }
}

fn encode(
    rows: &[CatalogMetric],
    resource: &OtlpResource,
    start: u64,
    time: u64,
    memory: &Arc<MemoryBudget>,
) -> Result<Payload> {
    // Per row allow a map entry, a metric, point vector growth, both bucket arrays and framing.
    // Charge variable text and attributes separately, then allow both messages and encoding to coexist.
    let mut bound = 4096usize
        .checked_add(resource.encoded_len())
        .ok_or_else(overflow)?;
    for row in rows {
        bound = bound
            .checked_add(2048)
            .and_then(|n| n.checked_add(row.name().len()))
            .ok_or_else(overflow)?;
        for (key, value) in row.tags() {
            bound = bound
                .checked_add(256)
                .and_then(|n| n.checked_add(key.len()))
                .and_then(|n| n.checked_add(value.len()))
                .ok_or_else(overflow)?;
        }
    }
    let reservation = memory.reserve(bound.checked_mul(2).ok_or_else(overflow)?)?;
    let mut metrics = BTreeMap::new();
    for row in rows {
        let (unit, data) = match row {
            CatalogMetric::Gauge { unit, .. } => (
                unit_name(*unit),
                OtlpMetricData::Gauge(OtlpGauge::default()),
            ),
            CatalogMetric::Counter { .. } => (
                "",
                OtlpMetricData::Sum(OtlpSum {
                    temporality: CUMULATIVE,
                    monotonic: true,
                    points: vec![],
                }),
            ),
            CatalogMetric::Timer { .. } => (
                "s",
                OtlpMetricData::Histogram(OtlpHistogram {
                    temporality: CUMULATIVE,
                    points: vec![],
                }),
            ),
            CatalogMetric::DistributionSummary { unit, .. } => (
                unit_name(*unit),
                OtlpMetricData::Summary(OtlpSummary::default()),
            ),
        };
        let metric = metrics.entry(row.name()).or_insert_with(|| OtlpMetric {
            name: row.name().into(),
            unit: unit.into(),
            data: Some(data),
        });
        if metric.unit != unit {
            return Err(invalid("Conflicting OTLP metric units"));
        }
        let attributes = row
            .tags()
            .iter()
            .map(|(k, v)| string_attribute(k, v))
            .collect();
        match (metric.data.as_mut(), row) {
            (Some(OtlpMetricData::Gauge(gauge)), CatalogMetric::Gauge { value, .. }) => {
                gauge.points.push(OtlpNumberPoint {
                    attributes,
                    start: 0,
                    time,
                    value: *value,
                })
            }
            (Some(OtlpMetricData::Sum(sum)), CatalogMetric::Counter { count, .. }) => {
                sum.points.push(OtlpNumberPoint {
                    attributes,
                    start,
                    time,
                    value: *count,
                })
            }
            (
                Some(OtlpMetricData::Histogram(histogram)),
                CatalogMetric::Timer {
                    count,
                    total_ns,
                    cumulative_buckets,
                    ..
                },
            ) => {
                let count = u64::try_from(*count).map_err(|_| invalid("Negative timer count"))?;
                if count != cumulative_buckets.iter().sum::<u64>() {
                    return Err(invalid("Inconsistent timer bucket counts"));
                }
                histogram.points.push(OtlpHistogramPoint {
                    attributes,
                    start,
                    time,
                    count,
                    sum: total_ns / 1e9,
                    buckets: cumulative_buckets.to_vec(),
                    bounds: CatalogMetric::TIMER_BOUNDS_NS
                        .map(|ns| ns as f64 / 1e9)
                        .into(),
                });
            }
            (
                Some(OtlpMetricData::Summary(summary)),
                CatalogMetric::DistributionSummary {
                    count,
                    total,
                    percentiles,
                    ..
                },
            ) => {
                let count = u64::try_from(*count).map_err(|_| invalid("Negative summary count"))?;
                let quantiles = [0.5, 0.95, 0.99]
                    .into_iter()
                    .zip(*percentiles)
                    .map(|(quantile, value)| OtlpQuantile { quantile, value })
                    .collect();
                summary.points.push(OtlpSummaryPoint {
                    attributes,
                    start,
                    time,
                    count,
                    sum: *total,
                    quantiles,
                });
            }
            _ => return Err(invalid("Conflicting OTLP metric kinds")),
        }
    }
    let request = OtlpExportMetricsRequest {
        resources: vec![OtlpResourceMetrics {
            resource: resource.clone(),
            scopes: vec![OtlpScopeMetrics {
                scope: OtlpInstrumentationScope {
                    name: "rtdb".into(),
                },
                metrics: metrics.into_values().collect(),
            }],
        }],
    };
    Payload::encode(request, reservation)
}

#[cfg(test)]
mod tests;
