use std::{collections::BTreeMap, sync::Arc, time::Duration};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::{PrepareOptions};
use rtdb_unit_store::cache::BufferPool;
use rtdb_value::{error::Result, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

async fn query_with(source: &str, effects: Option<&rtdb_effects::Effects>) -> Result<Vec<Vec<Value>>> {
    let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]))?;
    let host = effects.map_or_else(rtdb_query::QueryHost::detached, rtdb_query::QueryHost::of_effects);
    let cancellation = CancellationToken::new();
    let context = QueryContext::hosted(catalog, host, rtdb_query::Observation::unobserved(), rtdb_query::ReadSettings::at(Timestamp(0), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)), MemoryBudget::new(1 << 25), QueryOptions::default(), &cancellation, &cancellation)?;
    let prepared = PreparedQuery::from_prepared(prepare(source, &context.catalog, &PrepareOptions::default())?, &context.memory)?;
    let mut cursor = prepared.execute(context, vec![]).await?;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        for row in 0..page.as_record_batch().num_rows() {
            rows.push(page.as_record_batch().schema().fields().iter().zip(page.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    Ok(rows)
}

#[test]
fn pg2_sleep_functions_cast_seconds_and_periods_to_milliseconds() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(1),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        for (sql, millis) in [
            ("SELECT PG_SLEEP(0.1)", 100),
            ("SELECT PG_SLEEP(0.1 + 0.1)", 200),
            ("SELECT PG_SLEEP_FOR('0.100 second')", 100),
            ("SELECT PG_SLEEP_FOR('0.01 minute')", 600),
        ] {
            let start = effects.monotonic().now();
            assert_eq!(query_with(sql, Some(&effects)).await.unwrap(), [vec![Value::Null]], "{sql}");
            assert_eq!(effects.monotonic().now().saturating_duration_since(start), Duration::from_millis(millis), "{sql}");
        }
    });
}

#[test]
fn sql_sleep_short_circuit_and_unevaluated_settings_do_not_wait() {
    let det = rtdb_effects::deterministic::DeterministicEffects::new(
        rtdb_effects::deterministic::Seed(2),
        rtdb_effects::deterministic::FaultPlan::empty(),
    ).unwrap();
    let effects = det.effects();
    det.block_on(async move {
        let start = effects.monotonic().now();
        assert_eq!(query_with("SELECT CASE WHEN TRUE THEN 7 ELSE PG_SLEEP(60.0) END, COALESCE(9, PG_SLEEP(60.0)), PG_SLEEP(NULL)", Some(&effects)).await.unwrap(), [vec![Value::I64(7), Value::I64(9), Value::Null]]);
        let database = DatabaseSnapshot::without_partitions(Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
        let prepared = prepare("SETTING SNAPSHOT_TIME=PG_SLEEP(60.0) SELECT 1", &catalog, &PrepareOptions::default()).unwrap();
        assert!(matches!(prepared.settings.snapshot_time, Some(rtdb_plan::SettingValue::Unevaluated { .. })));
        assert_eq!(effects.monotonic().now(), start);
        assert_eq!(query_with("SELECT PG_SLEEP(-0.1)", Some(&effects)).await.unwrap_err().message.as_deref(), Some("timeout value is negative"));
        assert!(query_with("SELECT PG_SLEEP(1)", Some(&effects)).await.is_err());
    });
}

#[tokio::test]
async fn sql_rejects_expression_only_random_calls() {
    for expression in ["RANDOM()", "custom.random()", r#""random"()"#] {
        assert!(query_with(&format!("SELECT {expression} FROM (VALUES (1), (2)) AS input(n)"), None).await.is_err(), "{expression}");
    }
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
