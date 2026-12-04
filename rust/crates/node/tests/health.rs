//! The node's health probes read the Multi databases placed on it.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rtdb_maintenance::CollectionObserver;
use rtdb_node::*;
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_tx::TransactionAuthorization;
use rtdb_tx::transact::Outcome;
use rtdb_types::{Anomaly, Result, StructFields, TableRef, Timestamp, Value};

#[path = "support/placed.rs"]
mod placed;
use placed::Placed;

struct Authority;
impl TransactionAuthorization for Authority { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
#[async_trait]
impl SessionIdentity for Authority {
    fn user(&self) -> Option<&str> { Some("xtdb") }
    async fn revalidate(&self, _: Timestamp) -> Result<()> { Ok(()) }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}
struct Observer;
impl CollectionObserver for Observer { fn table_failed(&self, table: Option<&TableRef>, error: &Anomaly) { panic!("unexpected collection failure for {table:?}: {error}"); } }
struct CatalogFixtures;
impl CatalogUsers for CatalogFixtures {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }

fn local() -> NodeServices {
    NodeServices::local(Arc::new(Authority), Arc::new(Observer), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures))
}

#[tokio::test]
async fn alive_counts_each_placed_writer_and_its_unflushed_bytes() {
    let placed = Placed::start(local()).await;
    placed.attach("other").await;
    let checks = HealthChecks::new(placed.node.clone());
    let receipt = placed.put("xtdb", "notes", vec![StructFields::from([("_id".to_owned(), Value::I64(1))])]).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
    let alive = checks.alive().await.unwrap();
    assert_eq!((alive.status, alive.body.as_str()), (200, "Alive."));
    assert_eq!(alive.headers["X-XTDB-Databases-Checked"], "2");
    assert_eq!(alive.headers["X-XTDB-Databases-Writing"], "2");
    assert_eq!(alive.headers["X-XTDB-Databases-Unhealthy"], "0");
    assert_ne!(alive.headers["X-XTDB-Unflushed-Bytes"], "0", "the put is not in a flushed root");
    assert_eq!(checks.started().status, 200);
    placed.stop().await;
}

#[tokio::test]
async fn finish_block_cuts_a_placed_writer_past_its_flush_age_and_refuses_an_unknown_database() {
    let placed = Placed::start(local()).await;
    let checks = HealthChecks::new(placed.node.clone());
    placed.put("xtdb", "notes", vec![StructFields::from([("_id".to_owned(), Value::I64(1))])]).await;
    placed.clock.advance(Duration::from_secs(61));
    let response = checks.finish_block(Some("xtdb")).await;
    assert_eq!((response.status, response.body.as_str()), (200, "Block flushed in 1 of 1 database(s)."));
    assert_eq!(checks.finish_block(Some("absent")).await.status, 500);
    assert_eq!(checks.finish_block(None).await.status, 200);
    placed.stop().await;
}
