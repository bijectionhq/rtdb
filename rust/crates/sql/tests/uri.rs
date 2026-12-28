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

fn context() -> Arc<QueryContext> {
    let state = PartitionState::empty(TrieConfig::new(32,32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    QueryContext::new(catalog,MemoryBudget::new(1 << 27),Timestamp(0),"UTC", rtdb_domain::scope::ScopeFilter::Database,QueryOptions::default(),&CancellationToken::new()).unwrap()
}
async fn query(source: &str) -> Result<Vec<Vec<V>>> {
    let context = context();
    let Statement::Query(relation) = prepare(source,&context.catalog,&PrepareOptions::default())?.statement else { panic!("query") };
    let mut cursor = PreparedQuery::new(relation)?.execute(context,vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() { rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field,array)| read_value(field,array.as_ref(),row)).collect::<Result<_>>()?); }
    }
    Ok(rows)
}
fn text(value: &str) -> V { V::Utf8(value.into()) }

#[tokio::test]
async fn sql_uri_literals_casts_and_all_seven_extractors_reach_the_shared_parser() {
    let source = "HtTp://user%3Apass@EXAMPLE.com:80/path%20name?q=%ED%A0%80+#";
    assert_eq!(query(&format!("SELECT URI '{source}',CAST('{source}' AS URI),CAST(URI '{source}' AS VARCHAR) AS test_output_3")).await.unwrap(),[vec![V::Uri(source.into()),V::Uri(source.into()),text(source)]]);
    assert_eq!(query(&format!("SELECT URI_SCHEME(u),URI_USER_INFO(u),URI_HOST(u),URI_PORT(u),URI_PATH(u),URI_QUERY(u),URI_FRAGMENT(u) FROM (VALUES (URI '{source}')) AS t(u)")).await.unwrap(),
        [vec![text("HtTp"),text("user:pass"),text("EXAMPLE.com"),V::I32(80),text("/path name"),text("q=�+"),text("")]]);
    assert_eq!(query("SELECT URI_PATH(URI 'mailto:x?y'),URI_QUERY(URI 'mailto:x?y'),URI_HOST(URI 'http://bad_host'),URI_PORT(URI 'http://host:'),URI_PATH(URI 'http://host') AS test_output_5,URI_QUERY(URI 'http://host?') AS test_output_6").await.unwrap(),
        [vec![V::Null,V::Null,V::Null,V::Null,text(""),text("")]]);
    assert_eq!(query("SELECT URI_PATH(URI $u$/a%20b$u$),URI_HOST(URI E'https://example.com')").await.unwrap(),[vec![text("/a b"),text("example.com")]]);
    assert_eq!(query("SELECT CASE WHEN FALSE THEN CAST('bad space' AS URI) ELSE URI 'relative' END").await.unwrap(),[vec![V::Uri("relative".into())]]);
}

#[tokio::test]
async fn sql_uri_extraction_nulls_do_not_construct_a_uri() {
    assert_eq!(query("SELECT URI_SCHEME(NULL),URI_USER_INFO(NULL),URI_HOST(NULL),URI_PORT(NULL),URI_PATH(NULL),URI_QUERY(NULL),URI_FRAGMENT(NULL)").await.unwrap(),[vec![V::Null;7]]);
}

#[test]
fn sql_uri_literals_validate_during_binding_and_extractors_keep_dedicated_admission() {
    let context = context();
    for expression in ["URI 'bad space'", "URI 'http://[bad]'", "CASE WHEN FALSE THEN URI 'bad space' ELSE NULL END", "URI_PATH('http://host')", "URI_PATH()", "URI_PATH(NULL,NULL)", "custom.URI_PATH(NULL)", "\"uri_path\"(NULL)"] {
        assert!(prepare(&format!("SELECT {expression}"),&context.catalog,&PrepareOptions::default()).is_err(),"{expression}");
    }
    for expression in ["URI_PATH(NULL)", "URI_HOST(URI 'http://host')"] {
        assert!(prepare(&format!("SETTING SNAPSHOT_TIME={expression} SELECT 1"),&context.catalog,&PrepareOptions::default()).is_ok(),"{expression}");
    }
    for expression in ["URI_PATH()", "URI_PATH(NULL,NULL)", "custom.URI_PATH(NULL)", "\"uri_path\"(NULL)", "URI_PATH(URI 'bad space')"] {
        assert!(prepare(&format!("SETTING SNAPSHOT_TIME={expression} SELECT 1"),&context.catalog,&PrepareOptions::default()).is_err(),"{expression}");
    }
}

#[tokio::test]
async fn sql_uri_equality_groups_joins_and_orders_by_one_normal_form() {
    assert_eq!(query("SELECT URI 'HTTP://EXAMPLE.com/%ab' = URI 'http://example.com/%AB', URI 'HTTP://EXAMPLE.com/%ab' <> URI 'http://example.com/%AB', URI 'HTTP://EXAMPLE.com/%ab' IS NOT DISTINCT FROM URI 'http://example.com/%AB'").await.unwrap(),[vec![V::Bool(true),V::Bool(false),V::Bool(true)]]);
    let values = "(VALUES (URI 'HTTP://EXAMPLE.com/%ab'),(URI 'http://example.com/%AB'),(URI 'HTTP://EXAMPLE.com/%ab')) AS t(u)";
    // Every spelling here is one URI: DISTINCT, grouping, windows, set operations and joins put together what `=` equates.
    assert_eq!(query(&format!("SELECT COUNT(DISTINCT u) FROM {values}")).await.unwrap(),[vec![V::I64(1)]]);
    // MIN and MAX use the order, whose equality is `=`.
    assert_eq!(query(&format!("SELECT MIN(u) = MAX(u) FROM {values}")).await.unwrap(),[vec![V::Bool(true)]]);
    assert_eq!(query(&format!("SELECT DISTINCT u FROM {values}")).await.unwrap().len(),1);
    let groups = query(&format!("SELECT COUNT(*) AS n FROM {values} GROUP BY u ORDER BY n")).await.unwrap();
    assert_eq!(groups,[vec![V::I64(3)]]);
    let window = query(&format!("SELECT ROW_NUMBER() OVER (PARTITION BY u) AS n FROM {values} ORDER BY n")).await.unwrap();
    assert_eq!(window,[vec![V::I64(1)],vec![V::I64(2)],vec![V::I64(3)]]);
    assert_eq!(query("SELECT URI 'HTTP://EXAMPLE.com/%ab' UNION SELECT URI 'http://example.com/%AB'").await.unwrap().len(),1);
    assert_eq!(query("SELECT URI 'HTTP://EXAMPLE.com/%ab' INTERSECT SELECT URI 'http://example.com/%AB'").await.unwrap().len(),1);
    assert!(query("SELECT URI 'HTTP://EXAMPLE.com/%ab' EXCEPT SELECT URI 'http://example.com/%AB'").await.unwrap().is_empty());
    assert_eq!(query("SELECT COUNT(*) FROM (VALUES (URI 'HTTP://EXAMPLE.com/%ab')) AS a(u) JOIN (VALUES (URI 'http://example.com/%AB')) AS b(u) ON a.u=b.u").await.unwrap(),[vec![V::I64(1)]]);
    assert_eq!(query("SELECT COUNT(DISTINCT a) FROM (VALUES (ARRAY[URI 'HTTP://EXAMPLE.com/%ab']),(ARRAY[URI 'http://example.com/%AB'])) AS t(a)").await.unwrap(),[vec![V::I64(1)]]);
}

#[tokio::test]
async fn sql_uri_ordering_uses_the_normal_form_of_equality() {
    for (source, expected) in [
        ("SELECT URI 'a' < URI 'b'", true), ("SELECT URI 'a' <= URI 'b'", true), ("SELECT URI 'a' > URI 'b'", false),
        ("SELECT URI 'a' >= URI 'b'", false),
        // `=` holds exactly when `<=` and `>=` do: case in the scheme and host and in escapes is no difference.
        ("SELECT URI 'HTTP://EXAMPLE.com/%ab' <= URI 'http://example.com/%AB'", true),
        ("SELECT URI 'HTTP://EXAMPLE.com/%ab' >= URI 'http://example.com/%AB'", true),
        ("SELECT URI 'HTTP://EXAMPLE.com/%ab' < URI 'http://example.com/%AB'", false),
    ] { assert_eq!(query(source).await.unwrap(), [vec![V::Bool(expected)]], "{source}"); }
    assert_eq!(query("SELECT LEAST(URI 'b',URI 'a')").await.unwrap(),[vec![V::Uri("a".into())]]);
    assert_eq!(query("SELECT GREATEST(URI 'b',URI 'a')").await.unwrap(),[vec![V::Uri("b".into())]]);
    assert_eq!(query("SELECT u FROM (VALUES (URI 'b'),(URI 'a')) AS t(u) ORDER BY u").await.unwrap(),[vec![V::Uri("a".into())],vec![V::Uri("b".into())]]);
    assert_eq!(query("SELECT URI 'a' < NULL").await.unwrap(),[vec![V::Null]]);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
