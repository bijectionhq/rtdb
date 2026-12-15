#[path = "../../query/tests/support/mod.rs"]
mod support;

use std::{collections::BTreeMap,sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot,DatabaseSnapshot,PreparedQuery,QueryContext,QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::Result, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

async fn query(sql: &str) -> Vec<Vec<Value>> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    let context = QueryContext::new(catalog,MemoryBudget::new(1 << 27),Timestamp(0),"UTC", rtdb_value::labels::ReaderScope::Unrestricted,QueryOptions { sort_memory_bytes: 1,batch_rows: 1,..Default::default() },&CancellationToken::new()).unwrap();
    let Statement::Query(relation) = prepare(sql,&context.catalog,&PrepareOptions::default()).unwrap().statement else { panic!("expected query") };
    let mut cursor = PreparedQuery::new(relation).unwrap().execute(Arc::clone(&context),vec![]).await.unwrap();
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await.unwrap() {
        for row in 0..page.as_record_batch().num_rows() {
            rows.push(page.as_record_batch().schema().fields().iter().zip(page.as_record_batch().columns()).map(|(field,array)|read_value(field,array.as_ref(),row)).collect::<Result<Vec<_>>>().unwrap());
        }
    }
    drop(cursor);
    support::assert_spill_released(|| context.spill_bytes()).await;
    assert_eq!(context.memory.used_bytes(), 0);
    rows
}

#[tokio::test]
async fn stable_object_sort_reaches_order_window_array_and_percentile_consumers() {
    let source = "FROM (VALUES ('c',3),('b',1),('a',1),('d',2)) t(label,n)";
    assert_eq!(query(&format!("SELECT label {source} ORDER BY n LIMIT 3")).await,
        [vec![Value::Utf8("b".into())],vec![Value::Utf8("a".into())],vec![Value::Utf8("d".into())]]);
    assert_eq!(query(&format!("SELECT label,ROW_NUMBER() OVER (ORDER BY n) AS rn {source} ORDER BY rn")).await,
        [vec![Value::Utf8("b".into()),Value::I64(1)],vec![Value::Utf8("a".into()),Value::I64(2)],vec![Value::Utf8("d".into()),Value::I64(3)],vec![Value::Utf8("c".into()),Value::I64(4)]]);
    assert_eq!(query(&format!("SELECT ARRAY_AGG(label ORDER BY n),PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n),PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY n DESC) {source}")).await,
        [vec![Value::list(["b","a","d","c"].into_iter().map(|value|Value::Utf8(value.into())).collect()),Value::F64(1.5),Value::I64(2)]]);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
