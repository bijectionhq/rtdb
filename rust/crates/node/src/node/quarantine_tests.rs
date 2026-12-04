use std::time::{Duration, Instant};

use async_trait::async_trait;
use rtdb_format::database::proto::{LocalLog, LocalStorage, database_config};
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_replication::{INSTALL_REFUSED, QUARANTINED};
use rtdb_tx::Documents;
use rtdb_types::{StructFields, TableRef, Value};

use super::*;
use crate::session::AutonomousTxOptions;
use crate::{NodeOptions, NodeServices};

struct Services;
impl rtdb_tx::TransactionAuthorization for Services { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
impl rtdb_maintenance::CollectionObserver for Services { fn table_failed(&self, _: Option<&rtdb_types::TableRef>, _: &Anomaly) {} }
impl CatalogUsers for Services {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for Services { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
#[async_trait]
impl SessionIdentity for Services {
    fn user(&self) -> Option<&str> { Some("xtdb") }
    async fn revalidate(&self, _: Timestamp) -> Result<()> { Ok(()) }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}

async fn node() -> (Node, NodeDriver) {
    let services = NodeServices {
        resources: Arc::new(crate::NativeResources::default().with_lineage_secrets(Arc::new(rtdb_types::TestLineageSecret))),
        ..NodeServices::local(Arc::new(Services), Arc::new(Services), Arc::new(Services), Arc::new(Services))
    };
    Node::open(NodeOptions::default(), services).await.unwrap()
}

fn refused(position: u64) -> Anomaly {
    Anomaly::fault(INSTALL_REFUSED, "The record cannot be folded")
        .with_context("position", position.into())
        .with_context("reason", "rtdb/log-regressed".into())
}

async fn open(node: &Node, name: &str) -> OpenedDatabase {
    node.factory.open(name.into(), DatabaseConfig::default(), None, Arc::clone(&node.catalog), node.commands.clone(), &node.run.token)
        .await.unwrap()
}

fn local(directory: &std::path::Path) -> DatabaseConfig {
    DatabaseConfig {
        log: Some(database_config::Log::LocalLog(LocalLog { path: Some(directory.join("log").to_string_lossy().into_owned()), epoch: Some(0) })),
        storage: Some(database_config::Storage::LocalStorage(LocalStorage { path: Some(directory.join("store").to_string_lossy().into_owned()), epoch: Some(0) })),
        ..Default::default()
    }
}

fn put(node: &Node, id: i64) -> TxOp {
    let documents = Documents::new(vec![StructFields::from([("_id".into(), Value::I64(id))])], node.memory()).unwrap();
    TxOp::PutDocs { table: TableRef::new("public", "docs"), documents, valid_from: None, valid_to: None }
}

async fn ids(session: &mut NativeSession) -> Vec<Value> {
    let mut cursor = session.query_sql("SELECT _id FROM docs ORDER BY _id", vec![]).await.unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.batch();
        ids.extend((0..batch.num_rows()).map(|row| read_value(batch.schema().field(0), batch.column(0).as_ref(), row).unwrap()));
    }
    ids
}

#[tokio::test]
async fn a_quarantined_database_serves_the_rows_before_its_poisoned_record_and_refuses_writes() {
    let directory = tempfile::tempdir().unwrap();
    let (writer, driver) = node().await;
    let driver = tokio::spawn(driver.run());
    let database = writer.database_or_attach("held".into(), local(directory.path())).await.unwrap().unwrap();
    let mut session = writer.session("held", Arc::new(Services)).unwrap();
    assert!(session.state_mut().execute_tx(vec![put(&writer, 1), put(&writer, 2)], AutonomousTxOptions::default()).await.unwrap().committed());
    let last_good = database.logs.latest_replica_position().unwrap();
    assert!(session.state_mut().execute_tx(vec![put(&writer, 3)], AutonomousTxOptions::default()).await.unwrap().committed());
    drop((session, database));
    writer.shutdown();
    driver.await.unwrap().unwrap();
    drop(writer);

    let (reader, driver) = node().await;
    // A kernel position is one past its zero-based replica offset, so this quarantines the position just after `last_good`.
    let poisoned = u64::try_from(last_good.offset()).unwrap() + 2;
    reader.factory.quarantines.observe("held", &Err(refused(poisoned)), Instant::now());
    let driver = tokio::spawn(driver.run());
    let held = reader.database_or_attach("held".into(), local(directory.path())).await.unwrap().unwrap();
    assert!(held.read_only());
    let mut status = held.watch_status();
    tokio::time::timeout(Duration::from_secs(10), status.wait_for(|status| status.replica_position >= last_good)).await.unwrap().unwrap();

    let mut session = reader.session("held", Arc::new(Services)).unwrap();
    assert_eq!(ids(&mut session).await, vec![Value::I64(1), Value::I64(2)]);
    let refusal = session.state_mut().execute_tx(vec![put(&reader, 4)], AutonomousTxOptions::default()).await.unwrap_err();
    assert_eq!(refusal.code, QUARANTINED);
    assert_eq!(refusal.context.get("position").and_then(|position| position.as_u64()), Some(poisoned));
    drop((session, status, held));
    reader.shutdown();
    driver.await.unwrap().unwrap();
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
