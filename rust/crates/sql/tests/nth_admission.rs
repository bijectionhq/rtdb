use std::{collections::BTreeMap,sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot,DatabaseSnapshot,PreparedQuery,QueryContext,QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::value::Value as V};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    QueryContext::new(catalog,MemoryBudget::new(1 << 27),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions::default(),&CancellationToken::new()).unwrap()
}
async fn query(sql: &str,arguments: Vec<V>) -> Result<Vec<Vec<V>>> {
    let context = context();
    let result = async {
        let Statement::Query(relation) = prepare(sql,&context.catalog,&PrepareOptions::default())?.statement else { panic!("query") };
        let mut cursor = PreparedQuery::new(relation)?.execute(Arc::clone(&context),arguments).await?;
        let mut rows = Vec::new();
        while let Some(page) = cursor.next_batch().await? {
            let batch = page.as_record_batch();
            for row in 0..batch.num_rows() { rows.push(batch.schema().fields().iter().zip(batch.columns()).map(|(field,array)|read_value(field,array.as_ref(),row)).collect::<Result<_>>()?); }
        }
        Ok(rows)
    }.await;
    assert_eq!(context.memory.used_bytes(),0);
    result
}

#[tokio::test]
async fn subscripts_refine_and_validate_parameter_index_types() {
    assert_eq!(
        query("SELECT ARRAY[4,5][0], ARRAY[4,5][1], ARRAY[4,5][3], ARRAY[4,5][$1]", vec![V::I64(i64::MIN)]).await.unwrap(),
        [vec![V::Null, V::I64(4), V::Null, V::Null]],
    );
    assert_eq!(query("SELECT ARRAY[4,5][$1]",vec![V::I16(2)]).await.unwrap(),[vec![V::I64(5)]]);
    assert_eq!(query("SELECT ARRAY[4,5][$1]",vec![V::Null]).await.unwrap(),[vec![V::Null]]);
    for index in [V::F32(1.0),V::F64(1.0)] {
        assert_eq!(query("SELECT ARRAY[4,5][$1]",vec![index]).await.unwrap_err().code.name,"rtdb.lang/function-type-mismatch");
    }
    let context = context();
    assert_eq!(prepare("SELECT ARRAY[4,5][1.0]",&context.catalog,&PrepareOptions::default()).unwrap_err().code.name,"rtdb.lang/function-type-mismatch");
    assert_eq!(query("SELECT CHARACTER_LENGTH(7 -> 0)",vec![]).await.unwrap(),[vec![V::Null]]);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
