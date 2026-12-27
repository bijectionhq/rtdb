use super::*;
use rtdb_observe::registry::ObservedCounters;
use crate::{
    metric_export::{MetricsExporter, Role},
    metrics::trace::{OtlpKeyValue, OtlpValue},
    settings::{ModuleSettings, OtlpSettings},
};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use rtdb_outbound::binding::ExportEndpoint;
use rtdb_observe::{ExecutionError, ExecutionObserver, ExecutionTimer};
use tokio::net::TcpListener;

fn data<'a>(request: &'a OtlpExportMetricsRequest, name: &str) -> &'a OtlpMetricData {
    request.resources[0].scopes[0]
        .metrics
        .iter()
        .find(|m| m.name == name)
        .unwrap()
        .data
        .as_ref()
        .unwrap()
}

fn sum<'a>(request: &'a OtlpExportMetricsRequest, name: &str) -> &'a OtlpSum {
    let OtlpMetricData::Sum(sum) = data(request, name) else {
        panic!("expected sum")
    };
    sum
}

fn attribute<'a>(attributes: &'a [OtlpKeyValue], key: &str) -> &'a str {
    let kv = attributes.iter().find(|kv| kv.key == key).unwrap();
    let Some(OtlpValue::StringValue(value)) = &kv.value.as_ref().unwrap().value else {
        panic!("expected string")
    };
    value
}

#[test]
fn cumulative_timers_keep_exact_buckets_and_totals_across_rollover() {
    let memory = MemoryBudget::new(1 << 24);
    let registry =
        Registry::new("engine", memory.clone(), rtdb_effects::system::monotonic()).unwrap();
    registry.record_duration(ExecutionTimer::Query, Duration::from_secs(5));
    registry.record_error(ExecutionError::Query);
    registry.roll_step(60_001, false);
    registry.record_duration(ExecutionTimer::Query, Duration::from_secs(65));
    registry.record_error(ExecutionError::Query);
    let rows = registry.metrics().unwrap();
    let payload = encode(rows.rows(), &OtlpResource::default(), 10, 20, &memory).unwrap();
    let request = OtlpExportMetricsRequest::decode(payload.as_ref()).unwrap();
    let counter = sum(&request, "query.error");
    assert_eq!(counter.temporality, 2);
    assert!(counter.monotonic);
    let point = &counter.points[0];
    assert_eq!((point.start, point.time, point.value), (10, 20, 2.0));
    assert_eq!(attribute(&point.attributes, "node-id"), "engine");
    let OtlpMetricData::Histogram(histogram) = data(&request, "query.timer") else {
        panic!("expected histogram")
    };
    assert_eq!(histogram.temporality, 2);
    let point = &histogram.points[0];
    assert_eq!(
        (point.start, point.time, point.count, point.sum),
        (10, 20, 2, 70.0)
    );
    assert_eq!(point.buckets.len(), point.bounds.len() + 1);
    assert_eq!(
        point.buckets[point.bounds.iter().position(|v| *v == 5.0).unwrap()],
        1
    );
    assert_eq!(point.buckets.last(), Some(&1));
    assert_eq!(point.buckets.iter().sum::<u64>(), 2);
    let metrics = &request.resources[0].scopes[0].metrics;
    assert_eq!(
        metrics
            .iter()
            .find(|m| m.name == "query.timer")
            .unwrap()
            .unit,
        "s"
    );
    assert_eq!(
        metrics
            .iter()
            .find(|m| m.name == "rtdb.allocator.root.memory.limit")
            .unwrap()
            .unit,
        "By"
    );
}

#[test]
fn grouped_gauges_and_distribution_quantiles_retain_labels_units_and_payload_lease() {
    let memory = MemoryBudget::new(1 << 20);
    let gauge = |key: &str, value| CatalogMetric::Gauge {
        name: "used".into(),
        tags: BTreeMap::from([("disk".into(), key.into())]),
        unit: Some(CatalogMetricUnit::Bytes),
        value,
    };
    let rows = [
        gauge("a", 0.0),
        gauge("b", -1.5),
        CatalogMetric::DistributionSummary {
            name: "lag".into(),
            tags: BTreeMap::new(),
            unit: Some(CatalogMetricUnit::Seconds),
            count: 10,
            total: 3.75,
            maximum: 1.0,
            percentiles: [0.25, 0.8, 1.0],
        },
    ];
    let resource = OtlpResource::default();
    let payload = encode(&rows, &resource, 12, 34, &memory)
        .unwrap()
        .into_bytes();
    assert_eq!(memory.used_bytes(), payload.len());
    let request = OtlpExportMetricsRequest::decode(payload.clone()).unwrap();
    assert_eq!(request.resources[0].scopes[0].metrics.len(), 2);
    let OtlpMetricData::Gauge(gauge) = data(&request, "used") else {
        panic!("expected gauge")
    };
    assert_eq!(gauge.points.len(), 2);
    assert_eq!(gauge.points[0].value, 0.0);
    assert_eq!((gauge.points[1].time, gauge.points[1].value), (34, -1.5));
    assert_eq!(attribute(&gauge.points[1].attributes, "disk"), "b");
    let OtlpMetricData::Summary(summary) = data(&request, "lag") else {
        panic!("expected summary")
    };
    let point = &summary.points[0];
    assert_eq!(
        (point.start, point.time, point.count, point.sum),
        (12, 34, 10, 3.75)
    );
    assert_eq!(
        point
            .quantiles
            .iter()
            .map(|q| (q.quantile, q.value))
            .collect::<Vec<_>>(),
        [(0.5, 0.25), (0.95, 0.8), (0.99, 1.0)]
    );
    drop(payload);
    assert_eq!(memory.used_bytes(), 0);
    let low = MemoryBudget::new(512);
    assert!(encode(&rows, &resource, 12, 34, &low).is_err());
    assert_eq!(low.used_bytes(), 0);
}

async fn receive(listener: &TcpListener, status: u16, body: Vec<u8>) -> Bytes {
    let (stream, _) = listener.accept().await.unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let tx = std::sync::Mutex::new(Some(tx));
    let service =
        hyper::service::service_fn(move |request: http::Request<hyper::body::Incoming>| {
            let tx = tx.lock().unwrap().take().unwrap();
            let body = body.clone();
            async move {
                assert_eq!(request.method(), http::Method::POST);
                assert_eq!(request.uri().path(), "/api/v1/otlp/v1/metrics");
                assert_eq!(
                    request.headers()[http::header::CONTENT_TYPE],
                    "application/x-protobuf"
                );
                tx.send(request.into_body().collect().await.unwrap().to_bytes())
                    .unwrap();
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/x-protobuf")
                    .header("retry-after", "0")
                    .body(Full::new(Bytes::from(body)))
            }
        });
    hyper::server::conn::http1::Builder::new()
        .keep_alive(false)
        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
        .await
        .unwrap();
    rx.await.unwrap()
}

#[tokio::test]
async fn periodic_export_retries_identical_bytes_and_accounts_for_partial_and_terminal_failures() {
    let effects = rtdb_effects::system::effects();
    let network: Arc<dyn rtdb_net::Network> =
        Arc::new(rtdb_net::TcpNetwork::new(effects.monotonic().clone()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = ExportEndpoint {
        url: format!("http://{}/api/v1/otlp/v1/metrics", listener.local_addr().unwrap()),
        anchors: None,
    };
    let settings = OtlpSettings::new(endpoint, Duration::from_millis(20)).unwrap();
    let memory = MemoryBudget::new(1 << 24);
    let registry = Registry::new("node-a", memory.clone(), effects.monotonic().clone()).unwrap();
    let process = Process {
        instance: "member-7".into(),
        role: Role::Follower,
        cell: "cell-a".into(),
        pool: "pool-b".into(),
    };
    let (handle, exporter) = MetricsExporter::open(
        &[ModuleSettings::Otlp(settings)],
        #[cfg(feature = "cloudwatch")] None,
        registry.clone(),
        process,
        ObservedCounters { series: Vec::new(), totals: Arc::new(Vec::new) },
        &effects,
        &network,
    )
    .unwrap()
    .unwrap();
    let points = registry.metrics().unwrap().rows().len() as f64;
    let task = tokio::spawn(exporter.run());
    tokio::time::timeout(Duration::from_secs(5), async {
        let first = receive(&listener, 503, vec![]).await;
        let partial = OtlpExportMetricsResponse {
            partial_success: Some(OtlpExportMetricsPartialSuccess {
                rejected_data_points: 2,
                error_message: "bad points".into(),
            }),
        };
        assert_eq!(
            first,
            receive(&listener, 200, partial.encode_to_vec()).await
        );
        let request = OtlpExportMetricsRequest::decode(first).unwrap();
        assert_eq!(request.resources.len(), 1);
        let resource = &request.resources[0];
        assert_eq!(resource.scopes[0].scope.name, "rtdb");
        for (key, value) in [
            ("service.name", "rtdb"),
            ("service.instance.id", "member-7"),
            ("rtdb.node.id", "node-a"),
            ("rtdb.role", "follower"),
            ("rtdb.cell", "cell-a"),
            ("rtdb.pool", "pool-b"),
        ] {
            assert_eq!(attribute(&resource.resource.attributes, key), value);
        }
        let second =
            OtlpExportMetricsRequest::decode(receive(&listener, 400, vec![]).await).unwrap();
        assert_eq!(
            sum(&second, "rtdb.metrics.otlp.exported").points[0].value,
            points - 2.0
        );
        assert_eq!(
            sum(&second, "rtdb.metrics.otlp.failed").points[0].value,
            2.0
        );
        let third = receive(&listener, 429, vec![]).await;
        for _ in 1..5 {
            assert_eq!(receive(&listener, 429, vec![]).await, third);
        }
        let next = OtlpExportMetricsRequest::decode(receive(&listener, 200, vec![]).await).unwrap();
        assert_eq!(
            sum(&next, "rtdb.metrics.otlp.failed").points[0].value,
            2.0 + 2.0 * points
        );
        assert_eq!(sum(&next, "rtdb.metrics.otlp.errors").points[0].value, 2.0);
        let initial = &sum(&request, "tx.error").points[0];
        let last = &sum(&next, "tx.error").points[0];
        assert!(initial.start > 0 && last.time > initial.time);
        assert_eq!(initial.start, last.start);
        handle.close();
        task.await.unwrap();
    })
    .await
    .unwrap();
    drop(registry);
    assert_eq!(memory.used_bytes(), 0);
}
