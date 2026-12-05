use std::sync::Arc;

use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_host::node_assembly::SearchFileFormat;
use rtdb_session::node_runtime::{Node, NodeServices};
use rtdb_session::connection::NativeSessionService;
use rtdb_auth::{DatabaseAccess, SessionIdentity};
use rtdb_session::connection::NativeSession;
use rtdb_session::connection::AutonomousTxOptions;
use rtdb_plan::{CatalogUser, CatalogUsers};
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_query::QueryCursor;
use rtdb_types::transaction_api::TransactionAuthorization;
use rtdb_tx::TxOp;
use rtdb_types::transaction_api::settlement::Outcome;
use rtdb_value::{error::Result, ordered::StructFields, id::TableRef, timestamp::Timestamp, value::Value};

#[path = "support/placed.rs"]
mod placed;
use placed::{Placed, TestClock};

struct Authority;
impl TransactionAuthorization for Authority { fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) } }
#[async_trait]
impl SessionIdentity for Authority {
    fn user(&self) -> Option<&str> { Some("xtdb") }
    async fn revalidate(&self, _: Timestamp) -> Result<()> { Ok(()) }
    fn authorize_database(&self, _: &str, _: DatabaseAccess) -> Result<()> { Ok(()) }
}
struct CatalogFixtures;
impl CatalogUsers for CatalogFixtures {
    fn users(&self) -> Result<CatalogRows<CatalogUser>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) }
    fn is_superuser(&self, _: &str) -> bool { false }
}
impl CatalogMetrics for CatalogFixtures { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }
fn local() -> NodeServices {
    rtdb_host::node_assembly::local_services_with_search_format(Arc::new(Authority), Arc::new(CatalogFixtures), Arc::new(CatalogFixtures), SearchFileFormat::Paged, &rtdb_metrics::ProcessClock)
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

fn ids(rows: Vec<Vec<Value>>) -> Vec<i64> {
    rows.into_iter().map(|row| match row[0] { Value::I64(id) => id, ref other => panic!("unexpected id {other:?}") }).collect()
}

/// Puts `vecs` row `id` under `label` at `embedding`.
async fn put_vector(placed: &Placed, id: i64, label: &str, embedding: [f64; 2]) {
    let document = StructFields::from([
        ("_id".to_owned(), Value::I64(id)),
        ("label".to_owned(), Value::Utf8(label.into())),
        ("embedding".to_owned(), Value::List(embedding.map(Value::F64).to_vec().into())),
    ]);
    let receipt = placed.put("xtdb", "vecs", vec![document]).await;
    assert!(matches!(receipt.outcome, Outcome::Then), "{:?}", receipt.outcome);
}

async fn commit(session: &mut NativeSession<NativeSessionService<Node>>, statement: &str) {
    assert!(session.state_mut().execute_tx(vec![sql(statement).into()], AutonomousTxOptions::default()).await.unwrap().committed(), "{statement}");
}

fn nearest(label: &str, approximate: bool) -> String {
    let opt_in = if approximate { " AND APPROXIMATE_NEAREST(embedding, ARRAY[1.0, 0.25], 3)" } else { "" };
    format!("SELECT _id FROM vecs WHERE label = '{label}'{opt_in} ORDER BY COSINE_DISTANCE(embedding, ARRAY[1.0, 0.25]), _id LIMIT 3")
}

#[tokio::test]
async fn approximate_nearest_ranks_exactly_without_a_vector_index() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    for (id, x, y) in [(1, 1.0, 0.0), (2, 0.0, 1.0), (3, 0.9, 0.3), (4, -1.0, 0.0)] {
        put_vector(&placed, id, "a", [x, y]).await;
    }
    let exact = ids(rows(session.query_sql(&nearest("a", false), vec![]).await.unwrap()).await);
    let approximate = ids(rows(session.query_sql(&nearest("a", true), vec![]).await.unwrap()).await);
    assert_eq!(exact, [3, 1, 2]);
    assert_eq!(approximate, exact);
    drop(session);
    placed.stop().await;
}

#[tokio::test]
async fn vector_index_definitions_require_their_options_and_show_in_the_catalog() {
    let placed = Placed::start(local()).await;
    let mut session = placed.node.session("xtdb", Arc::new(Authority)).unwrap();
    commit(&mut session, "INSERT INTO vecs RECORDS {_id: 1, label: 'a', embedding: [1.0, 0.0]}").await;
    for statement in [
        "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding)",
        "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'hnsw', recall = 0.9)",
        "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 1.5)",
    ] {
        let result = session.state_mut().execute_tx(vec![sql(statement).into()], AutonomousTxOptions::default()).await;
        assert!(result.map_or(true, |result| !result.committed()), "{statement}");
    }
    let partitioned = session.state_mut().execute_tx(vec![sql("CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) PARTITION BY (label) WITH (dimensions = 2, method = 'ivf', recall = 0.95)").into()], AutonomousTxOptions::default()).await;
    assert_eq!(partitioned.unwrap_err().code, "rtdb.multi/vector-partition", "a writer's vector index has no partition columns");
    commit(&mut session, "CREATE VECTOR INDEX vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 0.95)").await;
    commit(&mut session, "CREATE VECTOR INDEX IF NOT EXISTS vecs_embedding ON vecs (embedding) WITH (dimensions = 2, method = 'ivf', recall = 0.5)").await;
    let definition = rows(session.query_sql("SELECT column_name, partition_columns, dimensions, method, recall FROM xt.vector_indexes WHERE _id = 'vecs_embedding'", vec![]).await.unwrap()).await;
    assert_eq!(definition.len(), 1);
    assert_eq!(definition[0][0], Value::Utf8("embedding".into()));
    assert_eq!(definition[0][2], Value::I64(2));
    assert_eq!(definition[0][3], Value::Utf8("ivf".into()));
    assert_eq!(definition[0][4], Value::F64(0.95), "IF NOT EXISTS leaves the first definition");
    commit(&mut session, "DROP VECTOR INDEX vecs_embedding").await;
    assert!(rows(session.query_sql("SELECT _id FROM xt.vector_indexes", vec![]).await.unwrap()).await.is_empty());
    drop(session);
    placed.stop().await;
}
