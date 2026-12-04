use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_maintenance::CollectionObserver;
use rtdb_node::*;
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_tx::TransactionAuthorization;
use rtdb_tx::transact::{Op, Outcome, ValidTime, ValidTimeBound};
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
fn document(id: i64, fields: impl IntoIterator<Item = (&'static str, Value)>) -> StructFields<Value> {
    [("_id".to_owned(), Value::I64(id))].into_iter().chain(fields.into_iter().map(|(column, value)| (column.to_owned(), value))).collect()
}
fn valid_from(micros: i64) -> Option<ValidTime> {
    Some(ValidTime::new(ValidTimeBound::Instant(Timestamp(micros)), ValidTimeBound::Instant(Timestamp::MAX)).unwrap())
}

#[tokio::test]
async fn versions_one_transaction_wrote_resolve_in_its_order_after_compaction_splits_them_by_recency() {
    let placed = placed().await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    let docs = TableRef::new("public", "docs");
    let put = |value: &str, from: i64| Op::Put {
        table: docs.clone(), rows: vec![placed::row(document(1, [("v", Value::Utf8(value.into()))]), valid_from(from))], if_absent: false,
    };
    let receipt = placed.transact("xtdb", vec![put("a", 1_577_836_800_000_000), put("b", 1_609_459_200_000_000)]).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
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
    for (id, column, value) in [(0, "body", Value::Utf8("text".into())), (1, "body", Value::I64(42)), (2, "title", Value::Utf8("untitled".into())), (3, "body", Value::Utf8("more text".into()))] {
        let receipt = placed.put("xtdb", "docs", vec![document(id, [(column, value)])]).await;
        assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
    }
    placed.flush("xtdb").await;
    placed.compact_all("xtdb").await;
    assert_eq!(rows(session.query_sql("SELECT _id FROM docs ORDER BY _id", vec![]).await.unwrap()).await.len(), 4);
    drop(session);
    placed.stop().await;
}
