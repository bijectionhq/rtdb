#[path = "cloudwatch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cloudwatch_step;
use cloudwatch_step as step;

use std::{sync::Arc, time::Duration};
use aws_sdk_cloudwatch::{Client, primitives::DateTime, types::{Dimension, MetricDatum, StandardUnit}};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_observe::CatalogMetric;
use rtdb_value::error::{Anomaly, Result};
use super::{MetricPublisher, points::{Point, Points, Unit}};

pub(super) struct CloudWatch { clock: Arc<dyn bijection_effects::Monotonic>, client: Client, namespace: String, memory: Arc<MemoryBudget>, _reservation: Arc<MemoryReservation> }
impl CloudWatch {
    /// A publisher over the process's bound CloudWatch use: its scoped transport, region and explicit credentials.
    pub fn open(namespace: &str, memory: Arc<MemoryBudget>, scope: &rtdb_outbound::AwsScope, clock: Arc<dyn bijection_effects::Monotonic>) -> Result<Self> {
        let reservation = memory.reserve(step::publisher_bytes(namespace.len()).ok_or_else(|| invalid("CloudWatch namespace allocation size overflow"))?)?;
        let configuration = aws_config::SdkConfig::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(scope.region().to_owned()))
            .credentials_provider(scope.credentials().clone())
            .http_client(scope.http().clone())
            .build();
        Ok(Self { clock, client: Client::new(&configuration), namespace: namespace.to_owned(), memory, _reservation: reservation })
    }
}
#[async_trait::async_trait]
impl MetricPublisher for CloudWatch {
    async fn publish(&self, metrics: &[CatalogMetric], timestamp: i64) -> Result<()> {
        let points = Points::new(metrics, &self.memory)?;
        let mut failure = None;
        let mut remaining = points.values.as_slice();
        while !remaining.is_empty() {
            let count = batch_size(remaining, &self.namespace)?;
            let (points, rest) = remaining.split_at(count); remaining = rest;
            let _reservation = self.memory.reserve(request_size(points, &self.namespace)?)?;
            failure = step::first_failure(failure, self.send_batch(points, timestamp).await);
        }
        failure.map_or(Ok(()), Err)
    }
}

impl CloudWatch {
    async fn send_batch(&self, points: &[Point], timestamp: i64) -> Option<Anomaly> {
        let data = points.iter().map(|point| datum(point, timestamp)).collect();
        let request = self.client.put_metric_data().namespace(&self.namespace).set_metric_data(Some(data)).send();
        match bijection_effects::within(self.clock.as_ref(), Duration::from_secs(10), request).await {
            Some(result) => result.err().map(|error| invalid(format!("CloudWatch PutMetricData failed: {error}"))),
            None => Some(invalid("CloudWatch request deadline expired")),
        }
    }
}

fn datum(point: &Point, timestamp: i64) -> MetricDatum {
    let unit = match point.unit {
        Unit::None => StandardUnit::None,
        Unit::Count => StandardUnit::Count,
        Unit::Milliseconds => StandardUnit::Milliseconds,
        Unit::Bytes => StandardUnit::Bytes,
        Unit::Seconds => StandardUnit::Seconds,
    };
    let dimensions = point.tags.iter().map(|(key, value)| Dimension::builder().name(key).value(value).build());
    MetricDatum::builder().metric_name(&point.name).value(point.value)
        .timestamp(DateTime::from_millis(timestamp)).storage_resolution(60)
        .unit(unit).set_dimensions(Some(dimensions.collect())).build()
}

fn request_size(points: &[Point], namespace: &str) -> Result<usize> {
    let overflow = || invalid("CloudWatch metric allocation size overflow");
    let mut size = 65_536;
    for point in points {
        let mut strings = step::metric_strings(point.name.len(), namespace.len()).ok_or_else(overflow)?;
        for (key, value) in &point.tags {
            strings = step::tag_strings(strings, key.len(), value.len()).ok_or_else(overflow)?;
        }
        size = step::request_bytes(size, strings)
            .ok_or_else(|| invalid("CloudWatch request allocation size overflow"))?;
    }
    Ok(size)
}

fn batch_size(points: &[Point], namespace: &str) -> Result<usize> {
    let mut size = step::namespace_bytes(namespace.len()).ok_or_else(|| invalid("CloudWatch namespace size overflow"))?;
    let mut count = 0;
    for point in points.iter().take(step::point_cap(points.len())) {
        let mut bound = step::metric_bytes(point.name.len()).ok_or_else(|| invalid("CloudWatch metric size overflow"))?;
        for (key, value) in &point.tags {
            bound = step::dimension_bytes(bound, key.len(), value.len())
                .ok_or_else(|| invalid("CloudWatch dimension size overflow"))?;
        }
        let Some(end) = step::batch_end(size, bound) else { break };
        size = end;
        count += 1;
    }
    step::nonempty(count).ok_or_else(|| invalid("A CloudWatch metric exceeds the request byte limit"))
}

fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(crate::errors::CLOUDWATCH_EXPORT, message) }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn request_partitioning_limits_encoded_dimension_bytes_before_the_thousand_point_cap() {
        let points = (0..100).map(|_| Point { name: "fixture".into(), tags: (0..30).map(|index| (format!("dimension{index}"), "\u{1}".repeat(1024))).collect(), value: 1.0, unit: Unit::None }).collect::<Vec<_>>();
        let count = batch_size(&points, "fixture").unwrap(); assert!(count > 0 && count < 100);
        let oversized = Point { name: "x".repeat(1 << 20), tags: Default::default(), value: 1.0, unit: Unit::None };
        assert!(batch_size(&[oversized], "fixture").is_err());
    }
}
