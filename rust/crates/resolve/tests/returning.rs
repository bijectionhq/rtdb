use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::read::over_bare_snapshot;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_resolve::{ResolveContext, SqlResolve};
use rtdb_tx::resolution::Resolver as _;
use rtdb_tx::transaction_api::TransactionAuthorization;
use rtdb_tx::transaction_api::submission::SubmitOptions;
use rtdb_tx::{SqlArguments, resolution::ReturnedRows};
use rtdb_value::{error::Result, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

struct Authorization;
impl TransactionAuthorization for Authorization {
    fn check_role_membership(&self, _: &str, _: Option<&str>) -> Result<()> { Ok(()) }
}

#[tokio::test]
async fn returning_projects_the_same_rows_that_the_transaction_changes() {
    let memory = MemoryBudget::new(1 << 28);
    {
        let state = PartitionState::empty(Default::default(), rtdb_keys::memory::lineage_keys()).unwrap();
        let context = ResolveContext {
            database: "xtdb".into(),
            storage: Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())),
            memory: Arc::clone(&memory), query_options: QueryOptions::default(), side_indexes: Default::default(),
            cancellation: CancellationToken::new(), default_tz: "UTC".into(), authorization: Arc::new(Authorization),
            execution_observer: None, tracer: None,
        };
        let resolver = Arc::new(SqlResolve::new(context.clone()));
        let mut batch = resolver.open(over_bare_snapshot(state.value().snapshot()), Timestamp(100), SubmitOptions::default(), rtdb_value::labels::DecisionVisibility::unrestricted()).unwrap();
        let text = |value: &str| Value::Utf8(value.into());
        let cases = [
            ("INSERT INTO docs (_id,foo) VALUES (1,'bar') RETURNING * EXCLUDE foo",
             vec![vec![Value::I64(1)]]),
            ("INSERT INTO docs (_id,foo) VALUES (2,'bar'),(3,'wuf') RETURNING _id",
             vec![vec![Value::I64(2)], vec![Value::I64(3)]]),
            ("UPDATE docs SET foo='toto' WHERE _id=1 RETURNING _id+1,foo AS bar",
             vec![vec![Value::I64(2), text("toto")]]),
            ("DELETE FROM docs WHERE _id=3 RETURNING _id, foo",
             vec![vec![Value::I64(3), text("wuf")]]),
            ("INSERT INTO docs RECORDS {_id:4,foo:'records'} RETURNING foo",
             vec![vec![text("records")]]),
            ("UPDATE docs SET foo='bar' WHERE _id=2 RETURNING _id",
             vec![]),
        ];
        for (sql, expected) in cases {
            assert_eq!(returned_values(&batch.apply_returning(sql, None).await.unwrap()), expected, "{sql}");
        }
        let arguments = SqlArguments::from_rows(
            vec![vec![text("parameter"), Value::I64(4), text("returned")]], &memory,
        ).unwrap();
        let result = batch.apply_returning(
            "UPDATE docs SET foo=? WHERE _id=? RETURNING foo, ?", Some(&arguments),
        ).await.unwrap();
        assert_eq!(returned_values(&result), [vec![text("parameter"), text("returned")]]);
        let read = batch.read().unwrap();

        let catalog = CatalogSnapshot::new(
            "xtdb",
            BTreeMap::from([("xtdb".into(), DatabaseSnapshot::new(vec![read], Arc::clone(&context.storage), rtdb_query::open_source))])).unwrap();
        let query_context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(101), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &context.cancellation).unwrap();
        let plan = rtdb_sql::prepare_in("SELECT _id,foo FROM docs ORDER BY _id", &query_context.catalog, &Default::default(), &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap();
        let prepared = PreparedQuery::from_prepared(plan, &memory).unwrap();
        let mut cursor = prepared.execute(Arc::clone(&query_context), vec![]).await.unwrap();
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await.unwrap() {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() {
                rows.push(batch.schema().fields().iter().zip(batch.columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<Vec<_>>>().unwrap());
            }
        }
        assert_eq!(rows, [vec![Value::I64(1), Value::Utf8("toto".into())], vec![Value::I64(2), Value::Utf8("bar".into())], vec![Value::I64(4), Value::Utf8("parameter".into())]]);
    }
    assert_eq!(memory.used_bytes(), 0);
}

fn returned_values(result: &ReturnedRows) -> Vec<Vec<Value>> {
    let mut values = Vec::new();
    for page in result.batches() {
        let batch = page.as_record_batch();
        for row in 0..batch.num_rows() {
            values.push(batch.schema_ref().fields().iter().zip(batch.columns())
                .map(|(field, array)| read_value(field, array.as_ref(), row))
                .collect::<Result<Vec<_>>>().unwrap());
        }
    }
    values
}
