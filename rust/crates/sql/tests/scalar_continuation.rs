use std::{collections::BTreeMap,sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::Statement;
use rtdb_query::{CatalogSnapshot,DatabaseSnapshot,PreparedQuery,QueryContext,QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::value::Value as V};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> { context_on(rtdb_query::QueryHost::detached()) }
fn context_on(host: rtdb_query::QueryHost) -> Arc<QueryContext> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb",BTreeMap::from([("xtdb".into(),database)])).unwrap();
    let cancellation = CancellationToken::new();
    QueryContext::hosted(catalog, host, rtdb_query::Observation::unobserved(), rtdb_query::ReadSettings::at(Timestamp(0), "UTC", rtdb_query::Asker::in_public(Some("xtdb")), rtdb_domain::scope::ScopeFilter::Database, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)), MemoryBudget::new(1 << 27), QueryOptions::default(), &cancellation, &cancellation).unwrap()
}
async fn query_with(source: &str,arguments: Vec<V>,effects: Option<&rtdb_effects::Effects>) -> Result<Vec<Vec<V>>> {
    let context = context_on(effects.map_or_else(rtdb_query::QueryHost::detached, rtdb_query::QueryHost::of_effects));
    let result = async {
        let Statement::Query(relation) = prepare(source,&context.catalog,&PrepareOptions::default())?.statement else { panic!() };
        let mut cursor = PreparedQuery::new(relation)?.execute(Arc::clone(&context),arguments).await?;
        let mut rows = vec![];
        while let Some(batch) = cursor.next_batch().await? {
            for row in 0..batch.as_record_batch().num_rows() { rows.push(batch.as_record_batch().schema().fields().iter().zip(batch.as_record_batch().columns()).map(|(field,array)|read_value(field,array.as_ref(),row)).collect::<Result<_>>()?); }
        }
        Ok(rows)
    }.await;
    assert_eq!(context.memory.used_bytes(),0);
    result
}
async fn query(source: &str,arguments: Vec<V>) -> Result<Vec<Vec<V>>> { query_with(source, arguments, None).await }

#[test]
fn sql_scalar_arguments_select_nulls_before_payloads() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        for expression in [
            "1 / 0 + NULL", "NULL + 1 / 0", "1 / 0 < NULL", "1 / 0 <> NULL",
            "POWER(1 / 0,NULL)", "POWER(NULL,1 / 0)", "LOG(1 / 0,NULL)",
            "SUBSTRING(CAST(1 / 0 AS TEXT) FROM NULL)", "CAST(1 / 0 AS TEXT) || NULL",
            "REPLACE(CAST(1 / 0 AS TEXT),'x',NULL)", "STRING_TO_ARRAY(NULL,CAST(1 / 0 AS TEXT))", "FORMAT_TYPE(NULL,1 / 0)",
            "CAST(PG_SLEEP(0.005) AS BIGINT)", "-PG_SLEEP(0.005)", "NOT PG_SLEEP(0.005)",
            "ABS(PG_SLEEP(0.005))", "CURRENT_SCHEMAS(PG_SLEEP(0.005))", "CURRENT_SETTING(PG_SLEEP(0.005))", "URI_PATH(PG_SLEEP(0.005))", "CHAR_LENGTH(PG_SLEEP(0.005))",
        ] { assert_eq!(query_with(&format!("SELECT {expression}"),vec![],Some(&effects)).await.unwrap(),[vec![V::Null]],"{expression}"); }
        assert_eq!(effects.monotonic().now(),start);
        assert_eq!(query_with("SELECT (1 / 0) IS NULL,(1 / 0) IS TRUE,(1 / 0) IS FALSE,COALESCE(PG_SLEEP(0.005),7)",vec![],Some(&effects)).await.unwrap(),[vec![V::Bool(false),V::Bool(false),V::Bool(false),V::I64(7)]]);
        assert_eq!(effects.monotonic().now(),start);
    });
}

#[tokio::test]
async fn sql_case_tests_use_true_predicates_and_keep_control_selection() {
    assert_eq!(query("SELECT CASE WHEN 1 / 0 THEN 1 ELSE 2 END",vec![]).await.unwrap(),[vec![V::I64(2)]]);
    for expression in [
        "POWER(CASE WHEN 1 / 0 = 0 THEN 1 ELSE 2 END,NULL)",
        "POWER(CASE WHEN TRUE THEN 1 / 0 ELSE NULL END,NULL)",
        "GREATEST(1 / 0,NULL)", "NULLIF(1 / 0,NULL)",
    ] { assert_eq!(query(&format!("SELECT {expression}"),vec![]).await.unwrap_err().code.name,"rtdb.lang/division-by-zero","{expression}"); }
    assert_eq!(query("SELECT POWER(NULL,CASE WHEN 1 / 0 = 0 THEN 1 ELSE 2 END)",vec![]).await.unwrap(),[vec![V::Null]]);
    assert_eq!(query("SELECT ROUND('Infinity'::DOUBLE,1 / 0)",vec![]).await.unwrap_err().code.name,"rtdb.lang/division-by-zero");
    assert_eq!(query("SELECT LOG(1 / 0,CAST('invalid-number' AS DOUBLE))",vec![]).await.unwrap_err().code.name,rtdb_value::errors::NUMBER_FORMAT.name);
}

#[test]
fn sql_nullif_let_and_format_preserve_null_payload_effects() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(2),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        assert_eq!(query_with("SELECT NULLIF(PG_SLEEP(0.005),1 / 0)",vec![],Some(&effects)).await.unwrap(),[vec![V::Null]]);
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),std::time::Duration::from_millis(5));
        assert_eq!(query_with("SELECT FORMAT('%s',PG_SLEEP(0.005))",vec![],Some(&effects)).await.unwrap(),[vec![V::Utf8(String::new())]]);
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),std::time::Duration::from_millis(10));
    });
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
