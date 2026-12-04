use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_maintenance::CollectionObserver;
use rtdb_node::*;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_query::QueryCursor;
use rtdb_tx::{TransactionAuthorization, TxOp};
use rtdb_types::{Anomaly, Result, TableRef, Timestamp, Value};
use uuid::Uuid;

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
    NodeServices::local_with_search_format(Arc::new(Authority), Arc::new(Observer), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures), SearchFileFormat::Paged)
}

async fn ids(mut cursor: QueryCursor) -> Vec<i64> {
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let batch = batch.batch();
        for row in 0..batch.num_rows() {
            match read_value(batch.schema().field(0), batch.column(0).as_ref(), row).unwrap() {
                Value::I64(id) => ids.push(id),
                other => panic!("unexpected id {other:?}"),
            }
        }
    }
    ids
}

async fn commit(session: &mut NativeSession, statement: &str) {
    let op = TxOp::Sql { sql: statement.into(), args: None };
    assert!(session.state_mut().execute_tx(vec![op], AutonomousTxOptions::default()).await.unwrap().committed(), "{statement}");
}

const KEYSET: &str = "SELECT _id FROM orders WHERE customer = 'a' AND (priority > 1 OR (priority = 1 AND _id > 10)) ORDER BY priority, _id LIMIT 2";
const ORDERED: &str = "SELECT _id FROM orders WHERE customer = 'a' ORDER BY priority, _id";

fn orders() -> TableRef { TableRef::new("public", "orders") }

/// The ordered-index packs the live tries of `name`'s `orders` record.
async fn packs(placed: &Placed, name: &str) -> usize {
    let catalog = placed.trie_catalog(name).await;
    catalog.iter_tries(&orders()).flat_map(|trie| trie.derived_files())
        .filter(|(record, _)| record.kind() == rtdb_ordered_index::KIND)
        .map(|(_, object)| object.name).collect::<std::collections::BTreeSet<_>>().len()
}

async fn indexed_orders(placed: &Placed, session: &mut NativeSession) {
    commit(session, "CREATE INDEX orders_customer_priority ON orders (customer, priority, _id)").await;
    commit(session, "INSERT INTO orders RECORDS {_id: 10, customer: 'a', priority: 1}, {_id: 11, customer: 'a', priority: 1}, {_id: 12, customer: 'a', priority: 3}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
}

#[tokio::test]
async fn an_ordered_index_built_on_multi_serves_keyset_pages() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert!(packs(&placed, "xtdb").await > 0, "the pass published a pack through the writer");
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12]);

    commit(&mut session, "INSERT INTO orders RECORDS {_id: 13, customer: 'a', priority: 2}").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 13]);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn an_erased_indexed_row_never_appears_through_the_index() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert_eq!(ids(session.query_sql(ORDERED, vec![]).await.unwrap()).await, [10, 11, 12]);

    commit(&mut session, "ERASE FROM orders WHERE _id = 11").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [12], "before the index is rebuilt");
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [12]);
    assert_eq!(ids(session.query_sql(ORDERED, vec![]).await.unwrap()).await, [10, 12]);
    assert!(packs(&placed, "xtdb").await > 0, "the index is served again after the erase");
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn a_fork_child_reads_its_parents_ordered_index() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert!(packs(&placed, "xtdb").await > 0);

    let (parent_id, child_id) = (placed.database_id("xtdb"), Uuid::new_v4());
    let (at, root) = {
        let mut parent = placed.serving("xtdb").database().lock().await;
        let (at, root) = parent.forks().retained_root(None).await.unwrap();
        parent.forks().fork(rtdb_lineage::LineageDbId(child_id), at).await.unwrap();
        (at, root)
    };
    placed.cell.logs().bear_fork(child_id, parent_id, at, root, rtdb_db::ForkCut::Head, rtdb_db::DEFAULT_HISTORY_WINDOW).await.unwrap();
    let serving = Arc::new(MultiServing::new(placed.cell.writer(child_id, 1).await, Arc::clone(&placed.cell.memory)));
    let permit = placed.node.try_reserve_placed_open().unwrap().expect("a placed open slot is free");
    let placement = ApplicationPlacement { installation: child_id, directory_epoch: 1_000, segment: 0 };
    placed.node.attach_multi("child".into(), Arc::clone(&serving), placement, permit).await.unwrap();

    let child_catalog = Arc::clone(serving.database().lock().await.head().snapshot.trie_catalog_ref());
    let inherited = child_catalog.iter_tries(&orders()).flat_map(|trie| trie.derived_files())
        .any(|(record, _)| record.kind() == rtdb_ordered_index::KIND);
    assert!(inherited, "the child's root records its parent's packs");
    let mut child = placed.node.session("child", Arc::new(Authority)).unwrap();
    assert_eq!(ids(child.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12]);
    drop((session, child));
    serving.shutdown_writer().await.unwrap();
    placed.stop().await;
}

#[tokio::test]
async fn dropping_an_ordered_index_retires_its_packs() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    indexed_orders(&placed, &mut session).await;
    assert!(packs(&placed, "xtdb").await > 0);

    commit(&mut session, "DROP INDEX orders_customer_priority").await;
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(packs(&placed, "xtdb").await, 0, "no live trie records a pack of the dropped index");
    assert_eq!(ids(session.query_sql(KEYSET, vec![]).await.unwrap()).await, [11, 12], "the table still answers by scan");
    drop(session);
    placed.stop().await;
}
