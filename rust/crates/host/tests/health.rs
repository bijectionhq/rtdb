#![recursion_limit = "256"]

use std::{collections::BTreeMap, sync::Arc, time::Duration};
use base64::{Engine, engine::general_purpose::STANDARD};
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::node_runtime::{Node, NodeOptions, NodeServices};
use rtdb_auth::{AuthConfig, AuthUser, AuthUsers, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet, Secret};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_host::{health::{HealthConfig, HealthDriver}, prometheus};
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

struct Fixtures;
impl TransactionAuthorization for Fixtures { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
impl AuthUsers for Fixtures {
    fn users(&self) -> Result<CatalogRows<AuthUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for Fixtures {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(vec![
            CatalogMetric::Counter { name: "query.error".into(), tags: BTreeMap::new(), count: 3.0 },
            CatalogMetric::Counter {
                name: "query.empty_db".into(),
                tags: BTreeMap::from([("database".into(), String::new())]),
                count: 2.0,
            },
        ], Arc::new(())))
    }
}

#[tokio::test]
async fn health_listener_routes_real_requests_and_joins_idle_connections() {
    let services = rtdb_host::node_assembly::local_services(Arc::new(Fixtures), Arc::new(Fixtures), Arc::new(Fixtures));
    let (node, node_driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services).await.unwrap();
    let node_task = tokio::spawn(node_driver.run());
    let config = HealthConfig { drain_timeout: Duration::from_millis(100), ..Default::default() };
    let auth = Authenticator::open(
        AuthConfig::SingleRootUser { password: Secret::new("secret") },
        node.memory().clone(), node.clock().clone(), None,
    ).await.unwrap();
    let (health, driver) = HealthDriver::bind(config, &rtdb_net::TcpNetwork::new(node.monotonic()), node.clone(), Arc::new(Fixtures), auth, &CancellationToken::new()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let base = format!("http://{}", health.address());
    let endpoint = rtdb_outbound::InfrastructureEndpoint::new(&base, None).unwrap();
    let network = Arc::new(rtdb_net::TcpNetwork::new(rtdb_effects::system::monotonic()));
    let grant = rtdb_outbound::Infrastructure::new(network, vec![endpoint], None).unwrap();
    let client = rtdb_outbound::HttpClient::new(grant, MemoryBudget::new(1 << 20));
    let send = |method, path: &str, credential: Option<&str>| {
        let mut request = http::Request::builder().method(method).uri(format!("{base}/{path}"));
        if let Some(credential) = credential {
            request = request.header(http::header::AUTHORIZATION, credential);
        }
        client.stream(request.body(bytes::Bytes::new()).unwrap(),
            rtdb_outbound::NonZeroTimeout::from_secs(2).unwrap(), std::num::NonZeroUsize::new(1 << 20).unwrap())
    };
    for (path, body) in [("ready", "Ready."), ("alive", "Alive."), ("started", "Started.")] {
        let response = send(http::Method::GET, &format!("healthz/{path}"), None).await.unwrap();
        assert_eq!(response.status(), 200);
        assert!(response.headers().keys().all(|header| !header.as_str().starts_with("x-rtdb-")));
        assert_eq!(response.text().await.unwrap(), body);
    }
    for (method, path) in [
        (http::Method::GET, "metrics"),
        (http::Method::POST, "system/finish-block?db=absent"),
        (http::Method::GET, "system/unrecognized"),
    ] {
        let response = send(method, path, None).await.unwrap();
        assert_eq!(response.status(), 401);
        assert_eq!(response.text().await.unwrap(), "Authentication required");
    }
    let wrong = Some("Basic cnRkYjp3cm9uZw==");
    assert_eq!(send(http::Method::GET, "metrics", wrong).await.unwrap().status(), 401);
    let root = Some("Basic cnRkYjpzZWNyZXQ=");
    let response = send(http::Method::GET, "metrics", root).await.unwrap();
    assert_eq!(response.headers()["content-type"], "text/plain; version=0.0.4");
    assert!(response.text().await.unwrap().contains("query_error_total 3"));
    assert_eq!(send(http::Method::GET, "system/finish-block", root).await.unwrap().status(), 405);
    assert_eq!(send(http::Method::POST, "system/finish-block?db=absent", root).await.unwrap().status(), 404);
    assert_eq!(send(http::Method::GET, "missing", None).await.unwrap().status(), 404);
    let idle = tokio::net::TcpStream::connect(health.address().as_tcp().unwrap()).await.unwrap();
    health.shutdown();
    tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap().unwrap();
    drop(idle);
    assert!(tokio::net::TcpStream::connect(health.address().as_tcp().unwrap()).await.is_err());
    node.shutdown();
    node_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn node_wide_http_metrics_require_control_on_the_system_database() {
    let services = rtdb_host::node_assembly::local_services(Arc::new(Fixtures), Arc::new(Fixtures), Arc::new(Fixtures));
    let (node, node_driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services).await.unwrap();
    let node_task = tokio::spawn(node_driver.run());
    let password = PasswordHash::bcrypt("fixture").unwrap();
    let control = PolicyGrant::rights(RightSet::NONE).with_control().unwrap();
    let read = PolicyGrant::rights(RightSet::only(Right::Read).with(Right::ReadProtected));
    let auth = Authenticator::open(AuthConfig::UserList {
        users: ["ungranted", "reader", "tenant_operator", "system_operator"].into_iter()
            .map(|user| (user.into(), password.clone())).collect(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            ("reader".into(), [("rtdb".into(), read)].into()),
            ("tenant_operator".into(), [("tenant".into(), control.clone())].into()),
            ("system_operator".into(), [("rtdb".into(), control)].into()),
        ].into(),
    }, node.memory().clone(), node.clock().clone(), None).await.unwrap();
    let network = Arc::new(rtdb_net::TcpNetwork::new(node.monotonic()));
    let (health, driver) = HealthDriver::bind(HealthConfig::default(), network.as_ref(),
        node.clone(), Arc::new(Fixtures), auth, &CancellationToken::new()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let base = format!("http://{}", health.address());
    let endpoint = rtdb_outbound::InfrastructureEndpoint::new(&base, None).unwrap();
    let grant = rtdb_outbound::Infrastructure::new(network, vec![endpoint], None).unwrap();
    let client = rtdb_outbound::HttpClient::new(grant, MemoryBudget::new(1 << 20));
    for (user, visible) in [
        ("ungranted", false), ("reader", false), ("tenant_operator", false), ("system_operator", true),
    ] {
        let authorization = format!("Basic {}", STANDARD.encode(format!("{user}:fixture")));
        let request = http::Request::builder().method(http::Method::GET).uri(format!("{base}/metrics"))
            .header(http::header::AUTHORIZATION, authorization).body(bytes::Bytes::new()).unwrap();
        let response = client.stream(request, rtdb_outbound::NonZeroTimeout::from_secs(5).unwrap(),
            std::num::NonZeroUsize::new(1 << 20).unwrap()).await.unwrap();
        assert_eq!(response.status(), 200, "{user}");
        let body = response.text().await.unwrap();
        assert_eq!(body.contains("query_error_total 3"), visible, "{user}");
        assert_eq!(body.contains("query_empty_db_total{database=\"\"} 2"), visible, "{user}");
    }
    health.shutdown();
    task.await.unwrap().unwrap();
    node.shutdown();
    node_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn wildcard_health_bind_serves_probes_and_omits_operator_routes() {
    let services = rtdb_host::node_assembly::local_services(Arc::new(Fixtures), Arc::new(Fixtures), Arc::new(Fixtures));
    let (node, node_driver) = rtdb_host::node_assembly::open(NodeOptions::default(), services).await.unwrap();
    let node_task = tokio::spawn(node_driver.run());
    let auth = Authenticator::open(
        AuthConfig::SingleRootUser { password: Secret::new("secret") },
        node.memory().clone(), node.clock().clone(), None,
    ).await.unwrap();
    let config = HealthConfig { address: rtdb_net::NetAddress::Tcp(([0, 0, 0, 0], 0).into()), ..Default::default() };
    let (health, driver) = HealthDriver::bind(config, &rtdb_net::TcpNetwork::new(node.monotonic()), node.clone(), Arc::new(Fixtures), auth, &CancellationToken::new()).await.unwrap();
    let task = tokio::spawn(driver.run());
    let base = format!("http://127.0.0.1:{}", health.address().as_tcp().unwrap().port());
    let endpoint = rtdb_outbound::InfrastructureEndpoint::new(&base, None).unwrap();
    let network = Arc::new(rtdb_net::TcpNetwork::new(node.monotonic()));
    let grant = rtdb_outbound::Infrastructure::new(network, vec![endpoint], None).unwrap();
    let client = rtdb_outbound::HttpClient::new(grant, MemoryBudget::new(1 << 20));
    for (method, path, status) in [
        (http::Method::GET, "healthz/ready", 200),
        (http::Method::GET, "metrics", 404),
        (http::Method::POST, "system/finish-block?db=rtdb", 404),
    ] {
        let request = http::Request::builder().method(method).uri(format!("{base}/{path}"))
            .header(http::header::AUTHORIZATION, "Basic cnRkYjpzZWNyZXQ=")
            .body(bytes::Bytes::new()).unwrap();
        let response = client.stream(request, rtdb_outbound::NonZeroTimeout::from_secs(2).unwrap(),
            std::num::NonZeroUsize::new(1 << 20).unwrap()).await.unwrap();
        assert_eq!(response.status(), status);
    }
    health.shutdown();
    task.await.unwrap().unwrap();
    node.shutdown();
    node_task.await.unwrap().unwrap();
}

#[test]
fn prometheus_names_escaping_units_and_payload_lifetime() {
    let memory = MemoryBudget::new(1_000_000);
    let tags = BTreeMap::from([("node-id".into(), "line\n\"\\".into())]);
    let metrics = vec![
        CatalogMetric::Gauge { name: "node.tx.lag.MsgId".into(), tags: tags.clone(), unit: None, value: f64::NAN },
        CatalogMetric::Timer { name: "query.timer".into(), tags, count: 2, total_ns: 1_000_000_001.0, mean_ns: Some(500_000_000), max_ns: Some(750_000_000), p75_ns: Some(750_000_000), p95_ns: None, p99_ns: None, p999_ns: None, percentiles_ns: [750_000_000.0; 6] },
        CatalogMetric::DistributionSummary { name: "commit.lag".into(), tags: BTreeMap::new(), unit: None, count: 2, total: 3.25, maximum: 2.0, percentiles: [1.25, 2.0, 2.0] },
        CatalogMetric::Gauge { name: "allocator.memory".into(), tags: BTreeMap::new(), unit: Some(rtdb_observe::CatalogMetricUnit::Bytes), value: 42.0 },
        CatalogMetric::Gauge { name: "block.upload.seconds".into(), tags: BTreeMap::new(), unit: Some(rtdb_observe::CatalogMetricUnit::Seconds), value: 7.0 },
    ];
    let bytes = prometheus::render(&metrics, &memory).unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains("node_tx_lag_MsgId{node_id=\"line\\n\\\"\\\\\"} NaN"));
    assert!(text.contains("query_timer_seconds_sum{node_id=\"line\\n\\\"\\\\\"} 1.000000001\n"));
    for quantile in ["0.75", "0.85", "0.95", "0.98", "0.99", "0.999"] { assert!(text.contains(&format!("quantile=\"{quantile}\""))); }
    assert!(text.contains("commit_lag{quantile=\"0.5\"} 1.25\n"));
    assert!(text.contains("commit_lag_count 2\ncommit_lag_sum 3.25\n# HELP commit_lag_max  \n# TYPE commit_lag_max gauge\ncommit_lag_max 2\n"));
    assert!(text.contains("allocator_memory_bytes 42\n"));
    assert!(text.contains("block_upload_seconds 7\n"));
    assert!(!text.contains("block_upload_seconds_seconds"));
    let retained = bytes.slice(0..1);
    drop(bytes);
    assert!(memory.used_bytes() > 0);
    drop(retained);
    assert_eq!(memory.used_bytes(), 0);
    assert!(prometheus::render(&metrics, &MemoryBudget::new(100)).is_err());
}

#[test]
fn prometheus_families_carry_help_and_type_and_group_their_series() {
    let memory = MemoryBudget::new(1_000_000);
    let db = |name: &str| BTreeMap::from([("db".into(), name.into())]);
    let metrics = vec![
        CatalogMetric::Gauge { name: "rtdb.log.leader".into(), tags: db("a"), unit: None, value: 1.0 },
        CatalogMetric::Counter { name: "tx.error".into(), tags: BTreeMap::new(), count: 2.0 },
        CatalogMetric::Gauge { name: "rtdb.log.leader".into(), tags: db("b"), unit: None, value: 0.0 },
        CatalogMetric::Timer { name: "query.timer".into(), tags: BTreeMap::new(), count: 1, total_ns: 2e9, mean_ns: None, max_ns: Some(2_000_000_000), p75_ns: None, p95_ns: None, p99_ns: None, p999_ns: None, percentiles_ns: [2e9; 6] },
    ];
    let bytes = prometheus::render(&metrics, &memory).unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.starts_with("# HELP rtdb_log_leader  \n# TYPE rtdb_log_leader gauge\nrtdb_log_leader{db=\"a\"} 1\nrtdb_log_leader{db=\"b\"} 0\n"), "{text}");
    assert!(text.contains("# HELP tx_error_total  \n# TYPE tx_error_total counter\ntx_error_total 2\n"), "{text}");
    assert!(text.contains("# TYPE query_timer_seconds summary\nquery_timer_seconds{quantile=\"0.75\"} 2\n"), "{text}");
    assert!(text.contains("query_timer_seconds_count 1\nquery_timer_seconds_sum 2\n# HELP query_timer_seconds_max  \n# TYPE query_timer_seconds_max gauge\nquery_timer_seconds_max 2\n"), "{text}");
    assert_eq!(text.matches("# TYPE ").count(), 4);
    assert_eq!(text.matches("# HELP ").count(), 4);
}
