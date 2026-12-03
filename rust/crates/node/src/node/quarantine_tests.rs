use std::time::Instant;

use rtdb_plan::{CatalogMetric, CatalogMetrics, CatalogRows, CatalogUser, CatalogUsers};
use rtdb_replication::{INSTALL_REFUSED, QUARANTINED};

use super::*;
use crate::{NodeOptions, NodeServices};

struct Services;
impl rtdb_tx::TransactionAuthorization for Services { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
impl rtdb_maintenance::CollectionObserver for Services { fn table_failed(&self, _: Option<&rtdb_types::TableRef>, _: &Anomaly) {} }
impl CatalogUsers for Services {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for Services { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }

async fn node() -> (Node, NodeDriver) {
    let services = NodeServices::local(Arc::new(Services), Arc::new(Services), Arc::new(Services), Arc::new(Services));
    Node::open(NodeOptions::default(), services).await.unwrap()
}

fn refused(position: u64) -> Anomaly {
    Anomaly::fault(INSTALL_REFUSED, "The record cannot be folded")
        .with_context("position", position.into())
        .with_context("reason", "rtdb/journal-regressed".into())
}

async fn open(node: &Node, name: &str) -> OpenedDatabase {
    node.factory.open(name.into(), DatabaseConfig::default(), None, Arc::clone(&node.catalog), node.commands.clone(), &node.run.token)
        .await.unwrap()
}

#[tokio::test]
async fn a_quarantined_database_opens_read_only_and_refuses_writes_with_its_quarantine() {
    let (node, _driver) = node().await;
    node.factory.quarantines.observe("held", &Err(refused(5)), Instant::now());

    let opened = open(&node, "held").await;
    assert!(opened.database.read_only());
    let refusal = opened.database.require_writable().unwrap_err();
    assert_eq!(refusal.code, QUARANTINED);
    assert_eq!(refusal.context.get("position").and_then(|position| position.as_u64()), Some(5));
}

#[tokio::test]
async fn a_driver_stopped_by_an_install_refusal_quarantines_its_database() {
    let (node, mut driver) = node().await;
    let database = node.catalog.database("xtdb").unwrap();
    let mut tasks = JoinSet::new();
    let stopped = driver.complete(DatabaseCompletion::Worker { database, result: Err(refused(7)) }, &mut tasks);
    assert_eq!(stopped.unwrap_err().code, INSTALL_REFUSED);
    assert_eq!(node.factory.quarantines.admit("xtdb", Instant::now()).unwrap_err().code, QUARANTINED);
}

#[tokio::test]
async fn an_unsupported_format_passes_through_without_quarantining() {
    let (node, _driver) = node().await;
    node.factory.quarantines.observe("moved", &Err(Anomaly::fault(rtdb_format::FORMAT_UNSUPPORTED, "A newer format")), Instant::now());

    let opened = open(&node, "moved").await;
    assert!(!opened.database.read_only());
    opened.database.require_writable().unwrap();
}
