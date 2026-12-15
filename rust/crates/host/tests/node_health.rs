//! Health and operator HTTP responses for a node with attached databases.
#![recursion_limit = "256"]

use std::sync::Arc;
use std::time::Duration;

use base64::{Engine, engine::general_purpose::STANDARD};
use rtdb_auth::{AuthConfig, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
use rtdb_budget::memory::MemoryBudget;
use rtdb_host::health::{HealthConfig, HealthDriver};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::node_runtime::NodeServices;
use tokio_util::sync::CancellationToken;
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::{error::Result, ordered::StructFields, value::Value};

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct CatalogFixtures;
impl CatalogMetrics for CatalogFixtures {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        Ok(CatalogRows::new(Vec::new(), Arc::new(())))
    }
}

fn local() -> NodeServices {
    rtdb_host::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(CatalogFixtures))
}

#[tokio::test]
async fn operator_http_flushes_only_authorized_attachments_and_never_scrapes() {
    let placed = Placed::start(local()).await;
    placed.attach("tenant-private").await;
    let receipt = placed.put("rtdb", "notes", vec![StructFields::from([("_id".to_owned(), Value::I64(1))])]).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
    placed.clock.advance(Duration::from_secs(61));

    let password = PasswordHash::bcrypt("fixture").unwrap();
    let read = PolicyGrant::rights(RightSet::only(Right::Read));
    let control = PolicyGrant::rights(RightSet::NONE).with_control().unwrap();
    let auth = Authenticator::open(AuthConfig::UserList {
        users: [("reader".into(), password.clone()), ("operator".into(), password)].into(),
        rules: vec![MethodRule::any(Method::Password)],
        grants: [
            ("reader".into(), [("rtdb".into(), read.clone()), ("unattached".into(), read)].into()),
            ("operator".into(), [("rtdb".into(), control.clone()), ("unattached".into(), control)].into()),
        ].into(),
    }, placed.node.memory().clone(), placed.node.monotonic(), None).await.unwrap();
    let network = Arc::new(rtdb_net::TcpNetwork::new(placed.node.monotonic()));
    let (listener, mut driver) = HealthDriver::bind(HealthConfig::default(), network.as_ref(),
        placed.node.memory().clone(), &CancellationToken::new()).await.unwrap();
    driver.attach_finish_block(placed.node.clone(), auth);
    let task = tokio::spawn(driver.run());
    let base = format!("http://{}", listener.address());
    let endpoint = rtdb_outbound::InfrastructureEndpoint::new(&base, None).unwrap();
    let grant = rtdb_outbound::Infrastructure::new(network, vec![endpoint], None).unwrap();
    let client = rtdb_outbound::HttpClient::new(grant, MemoryBudget::new(1 << 20));
    let send = |method, path: &str, user: &str| {
        let authorization = format!("Basic {}", STANDARD.encode(format!("{user}:fixture")));
        let request = http::Request::builder().method(method).uri(format!("{base}/{path}"))
            .header(http::header::AUTHORIZATION, authorization).body(bytes::Bytes::new()).unwrap();
        client.stream(request, rtdb_outbound::NonZeroTimeout::from_secs(5).unwrap(), std::num::NonZeroUsize::new(1 << 20).unwrap())
    };

    for path in ["metrics", "system/unrecognized"] {
        assert_eq!(send(http::Method::GET, path, "operator").await.unwrap().status(), 404);
    }

    assert_eq!(send(http::Method::POST, "system/finish-block?db=rtdb", "unknown").await.unwrap().status(), 401);
    assert_eq!(send(http::Method::GET, "system/finish-block", "operator").await.unwrap().status(), 405);
    for (user, database) in [("reader", "rtdb"), ("operator", "tenant-private"), ("operator", "unattached")] {
        let response = send(http::Method::POST, &format!("system/finish-block?db={database}"), user).await.unwrap();
        assert_eq!(response.status(), 404);
        assert_eq!(response.text().await.unwrap(), "Database not found");
    }
    for path in ["system/finish-block", "system/finish-block?db=", "system/finish-block?db=rtdb&db=tenant-private"] {
        let response = send(http::Method::POST, path, "operator").await.unwrap();
        assert_eq!(response.status(), 400);
    }
    let response = send(http::Method::POST, "system/finish-block?db=rtdb", "operator").await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.unwrap(), "Block flushed in 1 of 1 database(s).");
    listener.shutdown();
    task.await.unwrap().unwrap();
    placed.stop().await;
}

#[tokio::test]
async fn wildcard_probe_bind_never_mounts_the_loopback_operator_route() {
    let placed = Placed::start(local()).await;
    let auth = Authenticator::open(
        AuthConfig::SingleRootUser { password: rtdb_auth::Secret::new("secret") },
        placed.node.memory().clone(), placed.node.monotonic(), None,
    ).await.unwrap();
    let network = Arc::new(rtdb_net::TcpNetwork::new(placed.node.monotonic()));
    let config = HealthConfig { address: rtdb_net::NetAddress::Tcp(([0, 0, 0, 0], 0).into()), ..Default::default() };
    let (listener, mut driver) = HealthDriver::bind(config, network.as_ref(),
        placed.node.memory().clone(), &CancellationToken::new()).await.unwrap();
    driver.attach_finish_block(placed.node.clone(), auth);
    let task = tokio::spawn(driver.run());
    let base = format!("http://127.0.0.1:{}", listener.address().as_tcp().unwrap().port());
    let endpoint = rtdb_outbound::InfrastructureEndpoint::new(&base, None).unwrap();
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
    listener.shutdown();
    task.await.unwrap().unwrap();
    placed.stop().await;
}
