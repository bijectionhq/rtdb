//! Health and operator HTTP responses for a node with attached databases.
#![recursion_limit = "256"]

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use rtdb_auth::{AuthConfig, AuthUser, AuthUsers, Authenticator, Method, MethodRule, PasswordHash, PolicyGrant, Right, RightSet};
use rtdb_budget::memory::MemoryBudget;
use rtdb_host::health::{HealthConfig, HealthDriver};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::node_runtime::NodeServices;
use tokio_util::sync::CancellationToken;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::{error::Result, ordered::StructFields, timestamp::Timestamp, value::Value};

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct Authority;
impl TransactionAuthorization for Authority { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
struct CatalogFixtures;
impl AuthUsers for CatalogFixtures {
    fn users(&self) -> Result<CatalogRows<AuthUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for CatalogFixtures {
    fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> {
        let rows = ["rtdb", "tenant-private", "unattached"].into_iter().map(|name| CatalogMetric::Counter {
            name: "fixture.observations".into(),
            tags: [("database".into(), name.into())].into(),
            count: 1.0,
        }).collect();
        Ok(CatalogRows::new(rows, Arc::new(())))
    }
}

fn local() -> NodeServices {
    rtdb_host::node_assembly::local_services(Arc::new(Authority), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures))
}

#[tokio::test]
async fn operator_http_limits_metrics_and_flushes_to_authorized_attachments() {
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
    }, placed.node.memory().clone(), placed.node.clock().clone(), None).await.unwrap();
    let network = Arc::new(rtdb_net::TcpNetwork::new(placed.node.monotonic()));
    let (listener, driver) = HealthDriver::bind(HealthConfig::default(), network.as_ref(),
        placed.node.clone(), Arc::new(CatalogFixtures), auth, &CancellationToken::new()).await.unwrap();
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

    let response = send(http::Method::GET, "metrics", "reader").await.unwrap();
    assert_eq!(response.status(), 200);
    let body = response.text().await.unwrap();
    assert!(body.contains("database=\"rtdb\""));
    assert!(!body.contains("tenant-private"));
    assert!(!body.contains("unattached"));

    let response = send(http::Method::GET, "metrics", "operator").await.unwrap();
    assert_eq!(response.status(), 200);
    assert!(!response.text().await.unwrap().contains("database="));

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
