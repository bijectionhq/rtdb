use std::{collections::BTreeMap,sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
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
        let prepared = prepare(source,&context.catalog,&PrepareOptions::default())?;
        let mut cursor = PreparedQuery::from_prepared(prepared,&context.memory)?.execute(Arc::clone(&context),arguments).await?;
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
fn sql_between_symmetry_and_complex_subject_once_binding() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        assert_eq!(query_with("SELECT 7 BETWEEN ASYMMETRIC 10 AND 5,7 BETWEEN SYMMETRIC 10 AND 5,7 NOT BETWEEN SYMMETRIC 10 AND 5",vec![],Some(&effects)).await.unwrap(),[vec![V::Bool(false),V::Bool(true),V::Bool(false)]]);
        let start = effects.monotonic().now();
        assert_eq!(query_with("SELECT COALESCE(NULLIF(PG_SLEEP(0.005),NULL),7) BETWEEN SYMMETRIC 10 AND 5",vec![],Some(&effects)).await.unwrap(),[vec![V::Bool(true)]]);
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),std::time::Duration::from_millis(5));
        let start = effects.monotonic().now();
        assert_eq!(query_with("SELECT PG_SLEEP(0.005) BETWEEN 1 / 0 AND 1 / 0",vec![],Some(&effects)).await.unwrap(),[vec![V::Null]]);
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),std::time::Duration::from_millis(5));
        assert_eq!(query_with("SELECT v BETWEEN SYMMETRIC $1 AND $2 FROM (VALUES (1),(7),(12)) AS t(v) ORDER BY v",vec![V::I64(10),V::I64(5)],Some(&effects)).await.unwrap(),[vec![V::Bool(false)],vec![V::Bool(true)],vec![V::Bool(false)]]);
    });
}

#[test]
fn between_modes_keep_the_common_value_grammar_boundary() {
    for sql in ["SELECT 1 BETWEEN SYMMETRIC NOT TRUE AND 2","SELECT 1 BETWEEN ASYMMETRIC 0 AND NOT TRUE","SELECT 1 BETWEEN SYMMETRIC ASYMMETRIC 0 AND 2"] { assert!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_err(),"{sql}"); }
    assert!(rtdb_sql::parse_in("SELECT (1 BETWEEN SYMMETRIC 0 AND 2) BETWEEN ASYMMETRIC FALSE AND TRUE", &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_ok());
}

#[tokio::test]
async fn runtime_between_specializations_are_admitted_before_payload_selection() {
    let sql = "SELECT (COALESCE($1,$1) BETWEEN $2 AND $2) IS NULL";
    assert_eq!(query(sql,vec![V::IntervalYearMonth(1),V::IntervalMonthDayNano { months: 0,days: 1,nanoseconds: 0 }]).await.unwrap_err().code.name,"rtdb.lang/cannot-compare-different-unit-intervals");
    assert_eq!(query(sql,vec![V::FixedSizeList(vec![V::I64(1)].into()),V::FixedSizeList(vec![V::I64(2)].into())]).await.unwrap_err().code.name,"rtdb.lang/function-type-mismatch");
    assert_eq!(query("SELECT (COALESCE(1,2) BETWEEN 'a' AND 'z') IS NULL",vec![]).await.unwrap(),[vec![V::Bool(false)]]);
}

#[tokio::test]
async fn sql_between_preserves_literal_bounds_after_binding_a_complex_subject() {
    assert_eq!(query("SELECT '1970-01-01' BETWEEN DATE '1970-01-01' AND DATE '1970-01-01',COALESCE(DATE '1970-01-01') BETWEEN '1970-01-01' AND '1970-01-01'",vec![]).await.unwrap(),[vec![V::Bool(true),V::Bool(true)]]);
    assert!(query("SELECT COALESCE('1970-01-01') BETWEEN DATE '1970-01-01' AND DATE '1970-01-01'",vec![]).await.is_err());
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
