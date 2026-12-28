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
async fn sql_row_limits_accept_unsigned_literals_and_nonnegative_integer_parameters() {
    let rows = "(VALUES (1),(2),(3)) AS t(v)";
    assert_eq!(query(&format!("SELECT v FROM {rows} ORDER BY v LIMIT 1 OFFSET 1"),vec![]).await.unwrap(),[vec![V::I64(2)]]);
    assert_eq!(query(&format!("SELECT v FROM {rows} ORDER BY v OFFSET $1 ROWS FETCH NEXT $2 ROWS ONLY"),vec![V::I16(1),V::I64(1)]).await.unwrap(),[vec![V::I64(2)]]);
    assert_eq!(query(&format!("SELECT v FROM {rows} ORDER BY v FETCH FIRST ROW ONLY"),vec![]).await.unwrap(),[vec![V::I64(1)]]);
    assert_eq!(query(&format!("SELECT v FROM {rows} ORDER BY v FETCH FIRST ROW ONLY OFFSET 1 ROW"),vec![]).await.unwrap(),[vec![V::I64(2)]]);
    assert!(query("SELECT 1 LIMIT 0",vec![]).await.unwrap().is_empty());
    assert!(query("SELECT 1 OFFSET 9223372036854775807",vec![]).await.unwrap().is_empty());
    for value in [V::Null,V::I64(-1),V::F64(1.0),V::Utf8("1".into()),V::Bool(true),V::U64(u64::MAX)] {
        for source in ["SELECT 1 LIMIT $1","SELECT 1 OFFSET $1"] {
            assert_eq!(query(source,vec![value.clone()]).await.unwrap_err().code.name,"rtdb.query/expected-number","{source}: {value:?}");
        }
    }
}

#[tokio::test]
async fn sql_row_limit_opens_its_input_before_reading_the_limit_parameter() {
    let error = query("VALUES (1 / 0) LIMIT $1", vec![V::Utf8("1".into())]).await.unwrap_err();
    assert_eq!(error.code.name, "rtdb.lang/division-by-zero");
}

#[tokio::test]
async fn select_order_ordinals_and_qualified_columns_keep_distinct_targets() {
    let source = "SELECT t.m AS n, t.n AS m FROM (VALUES (1, 2), (2, 1)) AS t(n, m) GROUP BY t.n, t.m";
    for order in ["1", "n", "t.m"] {
        assert_eq!(query(&format!("{source} ORDER BY {order}"), vec![]).await.unwrap(), [
            vec![V::I64(1), V::I64(2)], vec![V::I64(2), V::I64(1)],
        ], "{order}");
    }
    for order in ["2", "m", "t.n"] {
        assert_eq!(query(&format!("{source} ORDER BY {order}"), vec![]).await.unwrap(), [
            vec![V::I64(2), V::I64(1)], vec![V::I64(1), V::I64(2)],
        ], "{order}");
    }
    for (order, message) in [
        ("0", "SQL column positions start at one"),
        ("3", "ORDER BY position is out of range"),
        ("18446744073709551616", "SQL column positions start at one"),
    ] {
        let error = query(&format!("{source} ORDER BY {order}"), vec![]).await.unwrap_err();
        assert_eq!((error.code.name, error.message.as_deref()), ("rtdb.sql/sql-error", Some(message)), "{order}");
    }
}

#[test]
fn sql_row_limit_syntax_rejects_expression_bounds_and_erased_limit_all() {
    let context = context();
    for source in [
        "SELECT 1 LIMIT -1","SELECT 1 LIMIT +1","SELECT 1 LIMIT (1)","SELECT 1 LIMIT 1+1",
        "SELECT 1 LIMIT NULL","SELECT 1 LIMIT ALL","SELECT 1 LIMIT ALL OFFSET 1","SELECT 1 OFFSET 1 LIMIT ALL",
        "SELECT 1 LIMIT 1.0","SELECT 1 LIMIT 1e0","SELECT 1 LIMIT 9223372036854775808",
        "SELECT 1 OFFSET ABS(1)","SELECT 1 OFFSET (1)","SELECT 1 FETCH FIRST (1) ROWS ONLY",
        "SELECT 1 FETCH FIRST 1 PERCENT ROWS ONLY","SELECT 1 FETCH FIRST 1 ROW WITH TIES",
        "SELECT 1 LIMIT 1 FETCH FIRST 2 ROWS ONLY","SELECT 1 FETCH FIRST 1 ROW ONLY LIMIT 2",
    ] { assert!(prepare(source,&context.catalog,&PrepareOptions::default()).is_err(),"{source}"); }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
