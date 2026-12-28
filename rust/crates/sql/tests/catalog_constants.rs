use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::value::Value as V};
use tokio_util::sync::CancellationToken;

fn context(writes: bool) -> Arc<QueryContext> {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap().with_writes(writes);
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap()
}
async fn query(source: &str) -> Result<Vec<Vec<V>>> { query_as(false, source).await }

async fn query_as(writes: bool, source: &str) -> Result<Vec<Vec<V>>> {
    let context = context(writes);
    let Statement::Query(relation) = prepare(source, &context.catalog, &PrepareOptions::default())?.statement else { panic!("query") };
    let mut cursor = PreparedQuery::new(relation)?.execute(context, vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() { rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?); }
    }
    Ok(rows)
}

/// (Unrun.)
#[tokio::test]
async fn a_privilege_is_true_for_what_the_catalog_shows_and_the_connection_may_do() {
    for (call, reader, writer) in [
        ("has_table_privilege('pg_class', 'select')", true, true), ("pg_catalog.has_table_privilege('pg_catalog.pg_class', 'SELECT')", true, true),
        ("has_table_privilege('xtdb', 'pg_class', 'select')", true, true), ("has_table_privilege(current_user, 'pg_class'::regclass, 'select')", true, true),
        ("has_any_column_privilege('pg_class', 'insert, Select')", true, true), ("has_table_privilege('pg_class', 'insert')", false, false),
        ("has_table_privilege('pg_class', 'select with grant option')", false, false), ("has_table_privilege('pg_class', 'trigger')", false, false),
        ("has_schema_privilege('public', 'usage')", true, true), ("has_schema_privilege('xtdb', 'public', 'CREATE')", false, true),
        ("has_schema_privilege('pg_catalog', 'create')", false, false), ("has_schema_privilege(2200, 'create')", false, true),
    ] {
        for (writes, held) in [(false, reader), (true, writer)] {
            assert_eq!(query_as(writes, &format!("SELECT {call}")).await.unwrap(), [vec![V::Bool(held)]], "{call}, writes: {writes}");
        }
    }
    for call in ["has_table_privilege(NULL, 'select')", "has_schema_privilege('public', NULL)", "pg_table_is_visible(NULL)"] {
        assert_eq!(query(&format!("SELECT {call}")).await.unwrap(), [vec![V::Null]], "{call}");
    }
    assert_eq!(query("SELECT t.x FROM (VALUES (3)) t(x) WHERE has_table_privilege('pg_class', 'select')").await.unwrap(), [vec![V::I64(3)]]);
}

/// (Unrun.)
#[tokio::test]
async fn a_privilege_on_or_of_something_unknown_is_refused() {
    for call in ["has_table_privilege('docs', 'select')", "has_any_column_privilege('docs', 'select')", "has_table_privilege(7, 'select')",
        "has_table_privilege('pg_user', 'select')", "has_schema_privilege('nowhere', 'usage')", "has_table_privilege('pg_class', 'read')",
        "has_table_privilege('pg_class', 'select, read')", "has_schema_privilege('public', 'select')", "has_table_privilege('pg_class', '')",
        "has_table_privilege('somebody', 'pg_class', 'select')", "has_table_privilege(no_such_column, 'select')", "has_table_privilege('pg_class')"] {
        assert!(query(&format!("SELECT {call}")).await.is_err(), "{call}");
    }
}

#[tokio::test]
async fn catalog_introspection_functions_are_constants() {
    assert_eq!(query("SELECT pg_catalog.pg_get_userbyid(t.owner), pg_table_is_visible(t.oid) FROM (VALUES (10, 20)) t(owner, oid)").await.unwrap(),
        [vec![V::Utf8("rtdb".into()), V::Null]]);
    assert_eq!(query("SELECT pg_table_is_visible('pg_class'::regclass)").await.unwrap(), [vec![V::Bool(true)]]);
    assert_eq!(query("SELECT c.relname FROM pg_class c WHERE pg_table_is_visible(c.oid) IS NOT TRUE").await.unwrap(), Vec::<Vec<V>>::new());
    assert!(query("SELECT pg_get_userbyid(10)").await.is_err());
    assert_eq!(query("SELECT pg_get_expr(1, 2), pg_catalog.pg_get_expr(1, 2, true), pg_get_expr, pg_get_indexdef(1), pg_get_indexdef(1, 2, false), _pg_expandarray(ARRAY[1]), information_schema._pg_expandarray").await.unwrap(),
        [vec![V::Null; 7]]);
    assert!(query("SELECT pg_get_indexdef(1, 2)").await.is_err());
    assert_eq!(query("SELECT pg_advisory_unlock_all(), pg_catalog.pg_advisory_unlock_all()").await.unwrap(), [vec![V::Null; 2]]);
    for taken in ["pg_advisory_unlock_all(1)", "pg_advisory_lock(1)", "pg_try_advisory_lock(1)", "pg_advisory_unlock(1)"] {
        assert!(query(&format!("SELECT {taken}")).await.is_err(), "{taken}");
    }
    assert_eq!(query("SELECT t.close FROM (VALUES (3)) t(close)").await.unwrap(), [vec![V::I64(3)]]);
}

#[tokio::test]
async fn metabase_catalog_probes_plan_over_pg_catalog() {
    assert_eq!(query("SELECT tmp.table_schema, tmp.table_name,
            TRIM(BOTH '\"' FROM pg_catalog.pg_get_indexdef(tmp.ci_oid, tmp.pos, false)) AS field_name
        FROM (SELECT n.nspname AS table_schema, ct.relname AS table_name, ci.oid AS ci_oid,
                     (information_schema._pg_expandarray(i.indkey)).n AS pos
              FROM pg_catalog.pg_class ct
              JOIN pg_catalog.pg_namespace n ON ct.relnamespace = n.oid
              JOIN pg_catalog.pg_index i ON ct.oid = i.indrelid
              JOIN pg_catalog.pg_class ci ON ci.oid = i.indexrelid
              WHERE pg_catalog.pg_get_expr(i.indpred, i.indrelid) IS NULL
                AND n.nspname !~ '^information_schema|catalog_history|pg_') tmp
        WHERE tmp.pos = 1").await.unwrap(), Vec::<Vec<V>>::new());
    query("SELECT c.relname, pg_catalog.pg_get_userbyid(c.relowner) AS owner
        FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        WHERE pg_catalog.pg_table_is_visible(c.oid)").await.unwrap();
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
