//! One cumulative stream per configured destination. No work or backlog on instrument callers.
mod wire;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batch_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kind_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ledger_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod otlp_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod publication_step;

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
use bijection_effects::{Monotonic, Tick, WallClock};
use rtdb_observe::{CatalogMetric, CatalogMetricUnit, CatalogMetrics};
use rtdb_outbound::binding::Otlp;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{Process, invalid};
use rtdb_observe::registry::{MetricRegistration, MetricScope, ObservedSeries};
use crate::metrics::{
    Registry, overflow,
    trace::{OtlpInstrumentationScope, OtlpKeyValue, OtlpResource, nanos, string_attribute},
};
use crate::otlp::Payload;
use kind_step::{Kind, Series};
use ledger_step::Ledger;
use wire::*;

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
                publication_step::counters(
                    stats.exported.load(Ordering::Relaxed),
                    stats.failed.load(Ordering::Relaxed),
                    stats.errors.load(Ordering::Relaxed),
                ).into()
            }),
            MetricScope::Process,
        )
    }

    fn add(&self, (exported, failed): (u64, u64)) {
        self.exported.fetch_add(exported, Ordering::Relaxed);
        self.failed.fetch_add(failed, Ordering::Relaxed);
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
                result = self.publish(metrics.as_ref(), clock.as_ref(), wall.as_ref()) => self.note(result),
            }
            let next = self.next_tick(next, clock.now());
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                _ = clock.sleep_until(next) => (),
            }
        }
    }

    fn note(&self, result: Result<()>) {
        if let Err(error) = result {
            self.stats.errors.fetch_add(1, Ordering::Relaxed);
            tracing::warn!(code = error.code.name, "OTLP metric export failed");
        }
    }

    /// Skips missed ticks. A slow destination never queues snapshots.
    fn next_tick(&self, next: Tick, now: Tick) -> Tick {
        match publication_step::pending_tick(next, next <= now) {
            Some(pending) => pending,
            None => now.saturating_add(self.interval),
        }
    }

    async fn publish(
        &self,
        metrics: &dyn CatalogMetrics,
        clock: &dyn Monotonic,
        wall: &dyn WallClock,
    ) -> Result<()> {
        let deadline = clock.now().saturating_add(Duration::from_secs(batch_step::deadline_seconds()));
        let rows = tokio::select! {
            biased;
            _ = clock.sleep_until(deadline) => return Err(invalid("OTLP metric sampling deadline expired")),
            sample = metrics.sample() => sample?,
        };
        let time = nanos(wall.now());
        let mut ledger = ledger_step::opened(rows.rows().len());
        for batch in rows.rows().chunks(batch_step::batch_points()) {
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
            let answer = tokio::select! {
                biased;
                _ = clock.sleep_until(deadline) => Err(invalid("OTLP metric publication deadline expired")),
                result = send => result,
            };
            ledger = self.settle(ledger, batch.len() as u64, answer)?;
        }
        Ok(())
    }

    /// Counts what one batch of `count` points came to. An error ends the publication.
    fn settle(&self, held: Ledger, count: u64, answer: Result<u64>) -> Result<Ledger> {
        let (next, answer) = match answer {
            Ok(rejected) => (ledger_step::settled(&held, count, rejected), Ok(())),
            Err(error) => (ledger_step::abandoned(&held), Err(error)),
        };
        self.stats.add(ledger_step::gained(&held, &next));
        answer.map(|()| next)
    }
}

fn decode(body: &[u8]) -> Result<u64> {
    let response = OtlpExportMetricsResponse::decode(body)
        .map_err(|_| invalid("OTLP metrics endpoint returned invalid protobuf"))?;
    let partial = response.partial_success.map(|partial| {
        if publication_step::warn_response(partial.error_message.len()) {
            tracing::warn!("OTLP metrics response: {}", partial.error_message);
        }
        partial.rejected_data_points
    });
    otlp_step::point_count(publication_step::rejected(partial))
        .ok_or_else(|| invalid("Negative OTLP rejection count"))
}

fn kind_of(row: &CatalogMetric) -> Kind {
    match row {
        CatalogMetric::Gauge { .. } => Kind::Gauge,
        CatalogMetric::Counter { .. } => Kind::Counter,
        CatalogMetric::Timer { .. } => Kind::Timer,
        CatalogMetric::DistributionSummary { .. } => Kind::Summary,
    }
}

fn unit_name(row: &CatalogMetric) -> &'static str {
    let stated = match row {
        CatalogMetric::Gauge { unit, .. } | CatalogMetric::DistributionSummary { unit, .. } => *unit,
        CatalogMetric::Counter { .. } | CatalogMetric::Timer { .. } => None,
    };
    let in_bytes = stated.map(|unit| match unit {
        CatalogMetricUnit::Bytes => true,
        CatalogMetricUnit::Seconds => false,
    });
    batch_step::unit_label(kind_step::declared(kind_of(row), in_bytes))
}

/// Per row allow a map entry, a metric, point vector growth, both bucket arrays and framing. Charge variable text and
/// attributes separately, then allow both messages and encoding to coexist.
fn encoded_bound(rows: &[CatalogMetric], resource: &OtlpResource) -> Option<usize> {
    let mut bound = otlp_step::base_bytes(resource.encoded_len())?;
    for row in rows {
        bound = otlp_step::row_bytes(bound, row.name().len())?;
        for (key, value) in row.tags() {
            bound = otlp_step::tag_bytes(bound, key.len(), value.len())?;
        }
    }
    otlp_step::reserved_bytes(bound)
}

/// The metric of a row's kind, without points.
fn empty_metric(kind: Kind) -> OtlpMetricData {
    match kind {
        Kind::Gauge => OtlpMetricData::Gauge(OtlpGauge::default()),
        Kind::Counter => OtlpMetricData::Sum(OtlpSum {
            temporality: CUMULATIVE,
            monotonic: kind_step::monotonic(kind),
            points: vec![],
        }),
        Kind::Timer => OtlpMetricData::Histogram(OtlpHistogram {
            temporality: CUMULATIVE,
            points: vec![],
        }),
        Kind::Summary => OtlpMetricData::Summary(OtlpSummary::default()),
    }
}

fn timer_point(
    attributes: Vec<OtlpKeyValue>,
    start: u64,
    time: u64,
    count: i64,
    total_ns: f64,
    buckets: &[u64],
) -> Result<OtlpHistogramPoint> {
    let count = otlp_step::point_count(count).ok_or_else(|| invalid("Negative timer count"))?;
    let count = publication_step::timer_count(count, otlp_step::buckets_hold(buckets, count))
        .ok_or_else(|| invalid("Inconsistent timer bucket counts"))?;
    let second = f64::from(batch_step::second_nanos());
    Ok(OtlpHistogramPoint {
        attributes,
        start,
        time,
        count,
        sum: total_ns / second,
        buckets: buckets.to_vec(),
        bounds: CatalogMetric::TIMER_BOUNDS_NS
            .map(|ns| ns as f64 / second)
            .into(),
    })
}

fn summary_point(
    attributes: Vec<OtlpKeyValue>,
    start: u64,
    time: u64,
    count: i64,
    sum: f64,
    percentiles: [f64; 3],
) -> Result<OtlpSummaryPoint> {
    let count = otlp_step::point_count(count).ok_or_else(|| invalid("Negative summary count"))?;
    let quantiles = percentiles.into_iter().enumerate()
        .map(|(slot, value)| OtlpQuantile {
            quantile: f64::from(publication_step::quantile_percent(slot)) / 100.0,
            value,
        })
        .collect();
    Ok(OtlpSummaryPoint {
        attributes,
        start,
        time,
        count,
        sum,
        quantiles,
    })
}

fn point_vectors(data: &mut OtlpMetricData) -> Series<&mut Vec<OtlpNumberPoint>, &mut Vec<OtlpHistogramPoint>, &mut Vec<OtlpSummaryPoint>> {
    match data {
        OtlpMetricData::Gauge(gauge) => Series::Gauge(&mut gauge.points),
        OtlpMetricData::Sum(sum) => Series::Sum(&mut sum.points),
        OtlpMetricData::Histogram(histogram) => Series::Histogram(&mut histogram.points),
        OtlpMetricData::Summary(summary) => Series::Summary(&mut summary.points),
    }
}

fn point_values(row: &CatalogMetric) -> Series<f64, (i64, f64, &[u64]), (i64, f64, [f64; 3])> {
    match row {
        CatalogMetric::Gauge { value, .. } => Series::Gauge(*value),
        CatalogMetric::Counter { count, .. } => Series::Sum(*count),
        CatalogMetric::Timer { count, total_ns, cumulative_buckets, .. } => Series::Histogram((*count, *total_ns, cumulative_buckets)),
        CatalogMetric::DistributionSummary { count, total, percentiles, .. } => Series::Summary((*count, *total, *percentiles)),
    }
}

/// A previous row with the same name may have established another kind.
fn append_point(metric: &mut OtlpMetric, row: &CatalogMetric, start: u64, time: u64) -> Result<()> {
    let pair = metric.data.as_mut().map(point_vectors)
        .and_then(|target| kind_step::pair_series(target, point_values(row)))
        .ok_or_else(|| invalid("Conflicting OTLP metric kinds"))?;
    let attributes = row.tags().iter().map(|(k, v)| string_attribute(k, v)).collect();
    match pair {
        Series::Gauge((points, value)) | Series::Sum((points, value)) => {
            let start = publication_step::number_start(kind_step::accumulates(kind_of(row)), start);
            points.push(OtlpNumberPoint { attributes, start, time, value });
        }
        Series::Histogram((points, (count, total, buckets))) => {
            points.push(timer_point(attributes, start, time, count, total, buckets)?);
        }
        Series::Summary((points, (count, total, percentiles))) => {
            points.push(summary_point(attributes, start, time, count, total, percentiles)?);
        }
    }
    Ok(())
}

fn encode(
    rows: &[CatalogMetric],
    resource: &OtlpResource,
    start: u64,
    time: u64,
    memory: &Arc<MemoryBudget>,
) -> Result<Payload> {
    let reservation = memory.reserve(encoded_bound(rows, resource).ok_or_else(overflow)?)?;
    let mut metrics = BTreeMap::new();
    for row in rows {
        let unit = unit_name(row);
        let metric = metrics.entry(row.name()).or_insert_with(|| OtlpMetric {
            name: row.name().into(),
            unit: unit.into(),
            data: Some(empty_metric(kind_of(row))),
        });
        if !publication_step::same_unit(metric.unit.as_bytes(), unit.as_bytes()) {
            return Err(invalid("Conflicting OTLP metric units"));
        }
        append_point(metric, row, start, time)?;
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
