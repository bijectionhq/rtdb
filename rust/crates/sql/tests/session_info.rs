use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use {rtdb_storage_encoding::{logical::LogicalType, value::Value as V}, rtdb_value::{error::Result, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, MemoryBudget::new(1 << 27), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap()
}
async fn query(source: &str) -> Result<Vec<Vec<V>>> { query_in(context(), source).await }
async fn query_in(context: Arc<QueryContext>, source: &str) -> Result<Vec<Vec<V>>> {
    let Statement::Query(relation) = prepare(source, &context.catalog, &PrepareOptions::default())?.statement else { panic!("query") };
    let mut cursor = PreparedQuery::new(relation)?.execute(context, vec![]).await?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await? {
        for row in 0..batch.as_record_batch().num_rows() { rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?); }
    }
    Ok(rows)
}
fn text(value: &str) -> V { V::Utf8(value.into()) }

#[tokio::test]
async fn user_resolves_visible_columns_before_using_the_session_value() {
    for (source, expected) in [
        ("SELECT USER", "xtdb"),
        ("SELECT \"user\"", "xtdb"),
        ("SELECT user FROM (VALUES ('alice')) AS t(user)", "alice"),
        ("SELECT (SELECT user) FROM (VALUES ('alice')) AS t(user)", "alice"),
        ("SELECT user.u FROM (VALUES ('alice')) AS user(u)", "alice"),
        ("SELECT user FROM (VALUES (1)) AS t(n) WHERE USER = 'xtdb'", "xtdb"),
    ] {
        assert_eq!(query(source).await.unwrap(), [vec![text(expected)]], "{source}");
    }
    for source in ["SELECT \"USER\"", "SELECT t.user FROM (VALUES (1)) AS t(n)"] {
        assert_eq!(query(source).await.unwrap_err().code.name, "rtdb.plan/column-not-found", "{source}");
    }
    let error = query("SELECT user FROM (VALUES ('a')) t(user), (VALUES ('b')) u(user)").await.unwrap_err();
    assert!(error.message.as_deref().is_some_and(|message| message.contains("Ambiguous")), "{error}");
}

#[tokio::test]
async fn session_information_keywords_aliases_and_scalar_calls_share_reference_values() {
    assert_eq!(query("SELECT CURRENT_USER,CURRENT_CATALOG,CURRENT_SCHEMA,CURRENT_SCHEMA() AS test_output_4,CURRENT_DATABASE(),pg_catalog.CURRENT_SCHEMA(),CURRENT_SCHEMAS(TRUE),CURRENT_SCHEMAS(FALSE) AS test_output_8,CURRENT_SETTING('search_path'),CURRENT_SETTING('server_version_num') AS test_output_10").await.unwrap(),
        [vec![text("xtdb"),text("xtdb"),text("public"),text("public"),text("xtdb"),text("public"),V::list(vec![text("pg_catalog"),text("public")]),V::list(vec![text("public")]),text("public"),text("160000")]]);
    assert_eq!(query("SELECT CURRENT_SCHEMAS(NULL),CURRENT_SETTING(NULL)").await.unwrap(), [vec![V::Null,V::Null]]);
    assert_eq!(query("SELECT CURRENT_SETTING('xtdb.version')").await.unwrap(), [vec![text(rtdb_lang::env::version::runtime_version())]]);
    for source in ["SELECT VERSION()", "SELECT pg_catalog.VERSION()"] {
        assert_eq!(query(source).await.unwrap(), [vec![text(&format!("PostgreSQL 16 (XTDB {})", rtdb_lang::env::version::runtime_version()))]]);
    }
    let expected = match rtdb_lang::env::version::runtime_revision() {
        Some(revision) => format!("XTDB @ {} [{revision}]",rtdb_lang::env::version::runtime_version()),
        None => format!("XTDB @ {}",rtdb_lang::env::version::runtime_version()),
    };
    assert_eq!(query("SELECT xt.VERSION()").await.unwrap(), [vec![text(&expected)]]);
}

#[tokio::test]
async fn a_statement_without_an_account_or_a_session_makes_up_neither() {
    let of = |asker| {
        let settings = rtdb_query::ReadSettings::at(Timestamp(0), "UTC", asker, rtdb_domain::scope::ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal));
        QueryContext::hosted(context().catalog.clone(), rtdb_query::QueryHost::detached(), rtdb_query::Observation::unobserved(), settings, MemoryBudget::new(1 << 27), QueryOptions::default(), &CancellationToken::new(), &CancellationToken::new()).unwrap()
    };
    let refused = |error: rtdb_value::error::Anomaly| assert_eq!(error.code.name, "rtdb.lang/no-session-value");
    for source in ["SELECT current_user", "SELECT 1 FROM (VALUES ('rtdb')) t(owner) WHERE owner = current_user"] {
        refused(query_in(of(rtdb_query::Asker::in_public(None)), source).await.unwrap_err());
    }
    assert_eq!(query_in(of(rtdb_query::Asker::in_public(None)), "SELECT current_schema()").await.unwrap(), [vec![text("public")]]);
    for source in ["SELECT current_schema()", "SELECT current_schemas(false)", "SELECT current_setting('search_path')"] {
        refused(query_in(of(rtdb_query::Asker::nobody()), source).await.unwrap_err());
    }
}

#[tokio::test]
async fn current_catalog_accepts_an_optional_empty_call_and_one_qualifier() {
    for source in [
        "SELECT CURRENT_CATALOG, CURRENT_CATALOG()",
        "SELECT pg_catalog.CURRENT_CATALOG, pg_catalog.CURRENT_CATALOG()",
        "SELECT public.CURRENT_CATALOG, public.CURRENT_CATALOG()",
    ] {
        assert_eq!(query(source).await.unwrap(), [vec![text("xtdb"), text("xtdb")]], "{source}");
    }
    for source in ["SELECT CURRENT_CATALOG(1)", "SELECT pg_catalog.CURRENT_CATALOG(1)", "SELECT CURRENT_USER()"] {
        assert!(prepare(source, &context().catalog, &PrepareOptions::default()).is_err(), "{source}");
    }
    assert_eq!(query(r#"SELECT q."current_catalog" FROM (VALUES (5)) AS q("current_catalog")"#).await.unwrap(),
        [vec![V::I64(5)]]);
}

#[tokio::test]
async fn unsupported_session_settings_keep_the_requested_case_and_key() {
    let error=query("SELECT CURRENT_SETTING('Search_Path')").await.unwrap_err();
    assert_eq!(error.code.name,"rtdb.lang/unsupported-setting");
    assert_eq!(error.context["setting-name"],"Search_Path");
    for sql in ["SELECT CURRENT_SCHEMAS(1)","SELECT CURRENT_SETTING(TRUE)","SELECT CURRENT_DATABASE(1)"] {
        assert!(prepare(sql,&context().catalog,&PrepareOptions::default()).is_err(),"{sql}");
    }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
