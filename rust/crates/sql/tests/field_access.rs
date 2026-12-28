use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use {rtdb_storage_encoding::{logical::{LogicalType as L, ScalarType as S}, value::Value as V}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 26), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap()
}

async fn query(source: &str, argument: V) -> Result<(L, V)> {
    let context = context();
    let options = PrepareOptions { parameter_types: BTreeMap::from([(0, argument.logical_type())]), ..Default::default() };
    let Statement::Query(relation) = prepare(source, &context.catalog, &options)?.statement else { panic!("query") };
    let mut cursor = PreparedQuery::new(relation)?.execute(Arc::clone(&context), vec![argument]).await?;
    let ty = cursor.runtime_schema().fields()[0].data_type.clone();
    let batch = cursor.next_batch().await?.unwrap();
    let value = read_value(batch.as_record_batch().schema().field(0), batch.as_record_batch().column(0).as_ref(), 0)?;
    drop(batch);
    assert!(cursor.next_batch().await?.is_none());
    drop(cursor);
    assert_eq!(context.memory.used_bytes(), 0);
    Ok((ty, value))
}

#[tokio::test]
async fn sql_field_access_preserves_struct_fields_and_scalar_null_results() {
    assert_eq!(query("SELECT ($1).a", V::Null).await.unwrap(), (L::Null, V::Null));
    assert_eq!(query("SELECT (1 / 0).a", V::Null).await.unwrap(), (L::Null, V::Null));
    assert_eq!(query("SELECT ({a: FALSE}).a", V::Null).await.unwrap(), (L::Scalar(S::Bool), V::Bool(false)));
    assert_eq!(query("SELECT ({a: 1 / 0}).absent", V::Null).await.unwrap_err().code.name, "rtdb.lang/division-by-zero");
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
