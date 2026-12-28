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
fn sql_simple_case_binds_null_and_nonnull_operands_exactly_once() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        assert_eq!(query_with("SELECT CASE PG_SLEEP(0.005) WHEN 1 / 0 THEN 1 WHEN NULL THEN 2 ELSE 7 END",vec![],Some(&effects)).await.unwrap(),[vec![V::I64(7)]]);
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),std::time::Duration::from_millis(5));
        let start = effects.monotonic().now();
        assert_eq!(query_with("SELECT CASE COALESCE(NULLIF(PG_SLEEP(0.005),NULL),7) WHEN 1 THEN 1 WHEN 7 THEN 9 WHEN 1 / 0 THEN 10 ELSE 0 END",vec![],Some(&effects)).await.unwrap(),[vec![V::I64(9)]]);
        assert_eq!(effects.monotonic().now().saturating_duration_since(start),std::time::Duration::from_millis(5));
        assert_eq!(query_with("SELECT (CASE 1 WHEN 1 THEN 1 / 0 ELSE 2 END) + NULL",vec![],Some(&effects)).await.unwrap(),[vec![V::Null]]);
        assert_eq!(query_with("SELECT (CASE 1 WHEN 1 THEN 1 / 0 ELSE NULL END) + NULL",vec![],Some(&effects)).await.unwrap_err().code.name,"rtdb.lang/division-by-zero");
    });
}

#[tokio::test]
async fn sql_simple_case_admits_later_when_types_and_preserves_literal_coercion() {
    assert_eq!(query("SELECT CASE $1 WHEN 0 THEN 1 WHEN $2 THEN 2 ELSE 3 END",vec![V::Set(vec![]),V::Set(vec![])]).await.unwrap_err().code.name,"rtdb.lang/set-equality");
    assert_eq!(query("SELECT CASE WHEN TRUE THEN 1 ELSE CASE $1 WHEN $2 THEN 2 ELSE 3 END END",vec![V::Set(vec![]),V::Set(vec![])]).await.unwrap_err().code.name,"rtdb.lang/set-equality");
    assert_eq!(query("SELECT CASE '1970-01-01' WHEN DATE '1970-01-01' THEN 1 ELSE 2 END,CASE DATE '1970-01-01' WHEN '1970-01-01' THEN 1 ELSE 2 END",vec![]).await.unwrap(),[vec![V::I64(2),V::I64(1)]]);
}

#[tokio::test]
async fn simple_case_survives_column_replacement_and_explain_rendering() {
    assert_eq!(query("SELECT CASE v WHEN 1 THEN v + 10 WHEN 2 THEN v + 20 ELSE 0 END FROM (VALUES (1),(2),(3)) AS t(v) ORDER BY v",vec![]).await.unwrap(),[vec![V::I64(11)],vec![V::I64(22)],vec![V::I64(0)]]);
    let rows = query("EXPLAIN SELECT CASE 1 WHEN 1 THEN 2 ELSE 3 END AS v",vec![]).await.unwrap();
    let project = rows.iter().filter_map(|row| row[2].field("project")).find_map(|value| match value { V::Utf8(project) => Some(project), _ => None }).expect("project explanation");
    assert!(project.contains("(case 1 1 2 3)"),"{project}");
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
