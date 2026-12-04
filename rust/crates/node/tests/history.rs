use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_maintenance::CollectionObserver;
use rtdb_node::*;
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_tx::{TransactionAuthorization, TxOp};
use rtdb_types::{Anomaly, Result, TableRef, Timestamp, Value};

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
async fn placed() -> Placed {
    Placed::start(NodeServices::local(Arc::new(Authority), Arc::new(Observer), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures))).await
}
async fn rows(mut cursor: QueryCursor) -> Vec<Vec<Value>> {
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        let schema = batch.batch().schema();
        for row in 0..batch.batch().num_rows() {
            rows.push(schema.fields().iter().enumerate().map(|(column, field)| read_value(field, batch.batch().column(column).as_ref(), row).unwrap()).collect());
        }
    }
    rows
}
fn sql(statement: &str) -> TxOp { TxOp::Sql { sql: statement.into(), args: None } }

#[tokio::test]
async fn versions_one_transaction_wrote_resolve_in_its_order_after_compaction_splits_them_by_recency() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    let statements = vec![
        sql("INSERT INTO docs RECORDS {_id: 1, v: 'a', _valid_from: TIMESTAMP '2020-01-01Z'}"),
        sql("INSERT INTO docs RECORDS {_id: 1, v: 'b', _valid_from: TIMESTAMP '2021-01-01Z'}"),
    ];
    assert!(session.state_mut().execute_tx(statements, AutonomousTxOptions::default()).await.unwrap().committed());
    let queries = [
        ("SELECT v FROM docs FOR SYSTEM_TIME ALL FOR VALID_TIME AS OF TIMESTAMP '2022-06-01Z'", vec![vec![Value::Utf8("b".into())]]),
        ("SELECT v FROM docs FOR SYSTEM_TIME ALL FOR VALID_TIME AS OF TIMESTAMP '2020-06-01Z'", vec![vec![Value::Utf8("a".into())]]),
        ("SELECT v FROM docs FOR VALID_TIME AS OF TIMESTAMP '2022-06-01Z'", vec![vec![Value::Utf8("b".into())]]),
    ];
    for (query, expected) in &queries { assert_eq!(&rows(session.query_sql(query, vec![]).await.unwrap()).await, expected, "live: {query}"); }
    placed.flush("xtdb").await;
    for (query, expected) in &queries { assert_eq!(&rows(session.query_sql(query, vec![]).await.unwrap()).await, expected, "level 0: {query}"); }
    placed.compact_all("xtdb").await;
    let tries: Vec<String> = placed.trie_catalog("xtdb").await.current_tries(&TableRef::new("public", "docs")).iter().map(|trie| trie.key.to_string()).collect();
    assert!(tries.iter().any(|key| key.contains("-r")), "compaction split the versions by recency: {tries:?}");
    for (query, expected) in &queries { assert_eq!(&rows(session.query_sql(query, vec![]).await.unwrap()).await, expected, "compacted into {tries:?}: {query}"); }
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn compaction_merges_a_column_holding_text_numbers_and_nothing() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    for (id, record) in [(0, "body: 'text'"), (1, "body: 42"), (2, "title: 'untitled'"), (3, "body: 'more text'")] {
        assert!(session.state_mut().execute_tx(vec![sql(&format!("INSERT INTO docs RECORDS {{_id: {id}, {record}}}"))], AutonomousTxOptions::default()).await.unwrap().committed());
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(rows(session.query_sql("SELECT _id FROM docs ORDER BY _id", vec![]).await.unwrap()).await.len(), 4);
    drop(session);
    placed.stop().await;
}
