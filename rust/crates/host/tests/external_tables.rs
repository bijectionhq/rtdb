#![recursion_limit = "256"]

use std::sync::{Arc, Mutex};

use arrow_array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use rtdb_columnar::read_value;
use rtdb_observe::{CatalogMetric, CatalogMetrics, CatalogRows};
use rtdb_session::{
    ExternalComparison, ExternalFilter, ExternalPartition, ExternalScan, ExternalTableName, ExternalTableSource, ExternalTables,
    node_runtime::NodeServices, session::{AutonomousTxOptions, Session},
};
use rtdb_tx_contract::values::TxOp;
use rtdb_value::{error::Result, id::TableRef, value::Value};

#[path = "support/placed.rs"]
mod placed;
#[path = "fixtures/authz.rs"]
mod authz;
use placed::Placed;

struct NoMetrics;
impl CatalogMetrics for NoMetrics { fn metrics(&self) -> Result<CatalogRows<CatalogMetric>> { Ok(CatalogRows::new(Vec::new(), Arc::new(()))) } }

/// A table of prices in two partitions, which records what it was asked and tests no filter.
struct Prices { batches: Vec<RecordBatch>, asked: Mutex<Vec<ExternalScan>> }

struct Batches(std::vec::IntoIter<RecordBatch>);

#[async_trait]
impl ExternalPartition for Batches {
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>> { Ok(self.0.next()) }
}

#[async_trait]
impl ExternalTableSource for Prices {
    fn schema(&self) -> SchemaRef { schema() }
    async fn scan(&self, request: ExternalScan) -> Result<Vec<Box<dyn ExternalPartition>>> {
        let places: Vec<_> = request.columns.iter().map(|name| schema().index_of(name).unwrap()).collect();
        self.asked.lock().unwrap().push(request);
        Ok(self.batches.iter().map(|batch| {
            let page = batch.project(&places).unwrap();
            Box::new(Batches(vec![page].into_iter())) as Box<dyn ExternalPartition>
        }).collect())
    }
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("sku", DataType::Utf8, false), Field::new("price", DataType::Float64, true), Field::new("stock", DataType::Int64, false),
    ]))
}

fn page(sku: &[&str], price: &[Option<f64>], stock: &[i64]) -> RecordBatch {
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from(sku.to_vec())), Arc::new(Float64Array::from(price.to_vec())), Arc::new(Int64Array::from(stock.to_vec())),
    ];
    RecordBatch::try_new(schema(), columns).unwrap()
}

fn prices() -> Arc<Prices> {
    Arc::new(Prices {
        batches: vec![page(&["a", "b"], &[Some(1.5), Some(2.5)], &[10, 0]), page(&["c"], &[None], &[7])],
        asked: Mutex::default(),
    })
}

fn named(database: &str) -> ExternalTableName {
    ExternalTableName { database: database.into(), catalog: "lake".into(), table: TableRef::new("shop", "prices") }
}

async fn opened(source: Arc<Prices>) -> (Placed, Session, Arc<ExternalTables>) {
    use rtdb_auth::{PolicyGrant, Right, RightSet};
    let services: NodeServices = rtdb_engine::node_assembly::local_services(&rtdb_effects::system::effects(), Arc::new(NoMetrics));
    let tables = Arc::clone(&services.external_tables);
    tables.register(named("rtdb"), source).unwrap();
    let placed = Placed::start(services).await;
    let rights = RightSet::only(Right::Read).with(Right::Write).with(Right::ReadProtected);
    let principal = authz::configured_principal("rtdb", [("*".into(), PolicyGrant::rights(rights))].into(), placed.node.memory()).await;
    let session = placed.node.session("rtdb", principal).unwrap();
    (placed, session, tables)
}

async fn rows(session: &mut Session, sql: &str, arguments: Vec<Value>) -> Result<Vec<Vec<Value>>> {
    let mut cursor = session.query_sql(sql, arguments).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        let batch = batch.as_record_batch();
        for row in 0..batch.num_rows() {
            rows.push(batch.columns().iter().enumerate()
                .map(|(place, column)| read_value(batch.schema().field(place), column.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok(rows)
}

fn text(value: &str) -> Value { Value::Utf8(value.into()) }

#[tokio::test]
async fn a_statement_joins_and_aggregates_stored_and_external_rows() {
    let (placed, mut session, _) = opened(prices()).await;
    let insert = TxOp::sql("INSERT INTO orders RECORDS {_id: 1, sku: 'a', n: 2}, {_id: 2, sku: 'b', n: 4}, {_id: 3, sku: 'a', n: 1}, {_id: 4, sku: 'z', n: 9}".into(), None);
    assert!(session.state_mut().execute_tx(vec![insert.into()], AutonomousTxOptions::default()).await.unwrap().committed());
    let joined = rows(&mut session,
        "SELECT o.sku, SUM(o.n * p.price) AS total FROM orders AS o JOIN lake.shop.prices AS p ON o.sku = p.sku GROUP BY o.sku ORDER BY o.sku", vec![]).await.unwrap();
    assert_eq!(joined, [vec![text("a"), Value::F64(4.5)], vec![text("b"), Value::F64(10.0)]]);
    let unpriced = rows(&mut session,
        "SELECT o._id FROM orders AS o LEFT JOIN lake.shop.prices AS p ON o.sku = p.sku WHERE p.sku IS NULL", vec![]).await.unwrap();
    assert_eq!(unpriced, [vec![Value::I64(4)]]);
    placed.stop().await;
}

#[tokio::test]
async fn a_filter_is_offered_to_the_source_and_tested_again() {
    let source = prices();
    let (placed, mut session, _) = opened(Arc::clone(&source)).await;
    let found = rows(&mut session, "SELECT sku FROM lake.shop.prices WHERE stock > ? ORDER BY sku", vec![Value::I64(5)]).await.unwrap();
    assert_eq!(found, [vec![text("a")], vec![text("c")]]);
    let asked = source.asked.lock().unwrap().pop().unwrap();
    assert_eq!(asked.filters, [ExternalFilter { column: "stock".into(), comparison: ExternalComparison::Greater, value: Value::I64(5) }]);
    assert!(!asked.columns.contains(&"price".to_owned()), "a column that the statement does not read is not asked for");
    placed.stop().await;
}

#[tokio::test]
async fn a_count_asks_for_no_column() {
    let source = prices();
    let (placed, mut session, _) = opened(Arc::clone(&source)).await;
    assert_eq!(rows(&mut session, "SELECT COUNT(*) FROM lake.shop.prices", vec![]).await.unwrap(), [vec![Value::I64(3)]]);
    assert!(source.asked.lock().unwrap().pop().unwrap().columns.is_empty());
    placed.stop().await;
}

#[tokio::test]
async fn an_external_table_has_no_history_and_takes_no_write() {
    let (placed, mut session, _) = opened(prices()).await;
    for sql in [
        "SELECT sku FROM lake.shop.prices FOR ALL VALID_TIME",
        "SELECT sku FROM lake.shop.prices FOR SYSTEM_TIME AS OF TIMESTAMP '2020-01-01T00:00:00Z'",
        "SELECT _valid_from FROM lake.shop.prices",
    ] {
        assert!(rows(&mut session, sql, vec![]).await.is_err(), "{sql}");
    }
    let write = TxOp::sql("INSERT INTO docs SELECT sku AS _id FROM lake.shop.prices".into(), None);
    let written = session.state_mut().execute_tx(vec![write.into()], AutonomousTxOptions::default()).await;
    assert!(!written.is_ok_and(|outcome| outcome.committed()), "an external row decides no write");
    placed.stop().await;
}

#[tokio::test]
async fn a_table_is_seen_by_its_database_alone_and_until_it_is_removed() {
    let (placed, mut session, tables) = opened(prices()).await;
    tables.register(ExternalTableName { catalog: "other".into(), ..named("tenant") }, prices()).unwrap();
    assert!(rows(&mut session, "SELECT sku FROM other.shop.prices", vec![]).await.is_err());
    assert!(tables.register(named("rtdb"), prices()).is_err(), "the name is taken");
    assert!(tables.register(ExternalTableName { catalog: "rtdb".into(), ..named("rtdb") }, prices()).is_err());
    assert_eq!(rows(&mut session, "SELECT COUNT(*) FROM lake.shop.prices", vec![]).await.unwrap(), [vec![Value::I64(3)]]);
    assert!(tables.remove(&named("rtdb")));
    assert!(!tables.remove(&named("rtdb")));
    assert!(rows(&mut session, "SELECT COUNT(*) FROM lake.shop.prices", vec![]).await.is_err());
    placed.stop().await;
}

struct Undeclared;

#[async_trait]
impl ExternalTableSource for Undeclared {
    fn schema(&self) -> SchemaRef { Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)])) }
    async fn scan(&self, _: ExternalScan) -> Result<Vec<Box<dyn ExternalPartition>>> {
        let given = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let batch = RecordBatch::try_new(given, vec![Arc::new(Int64Array::from(vec![Some(1), None])) as ArrayRef]).unwrap();
        Ok(vec![Box::new(Batches(vec![batch].into_iter()))])
    }
}

#[tokio::test]
async fn a_batch_that_breaks_the_declared_schema_ends_the_statement() {
    let (placed, mut session, tables) = opened(prices()).await;
    let name = ExternalTableName { table: TableRef::new("shop", "undeclared"), ..named("rtdb") };
    tables.register(name, Arc::new(Undeclared)).unwrap();
    let error = rows(&mut session, "SELECT n FROM lake.shop.undeclared", vec![]).await.unwrap_err();
    assert_eq!(error.code.name, "rtdb.query/external-batch");
    placed.stop().await;
}
