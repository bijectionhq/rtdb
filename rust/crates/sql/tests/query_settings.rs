use rtdb_storage_encoding::ordered::StructFields;
use std::{collections::BTreeMap, sync::Arc};
use rtdb_columnar::read_value;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_plan::SettingValue;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_sql::PrepareOptions;
use rtdb_unit_store::cache::BufferPool;
use rtdb_format::trie::TrieConfig;
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use {rtdb_value::{time::Interval, error::Result, timestamp::Timestamp}, rtdb_storage_encoding::{id::TableRef, value::Value as V}};
use tokio_util::sync::CancellationToken;

fn context() -> Arc<QueryContext> {
    let memory = MemoryBudget::new(1 << 27);
    let index_memory = MemoryBudget::new(1 << 27);
    let state = PartitionState::empty(TrieConfig::new(32, 32).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    for (id, at, value) in [(0, 100, "old"), (1, 200, "new")] {
        let mut tx = TransactionBuffer::new(state.value().snapshot(), TransactionKey { tx_id: TxId(id), system_time: Timestamp(at) }, Arc::clone(&index_memory)).unwrap();
        tx.put(TableRef::new("public", "foo"), StructFields::from([("_id".into(), V::I64(1)), ("v".into(), V::Utf8(value.into()))]), Interval::new(Timestamp(10), Timestamp(30)).unwrap()).unwrap();
        state.apply(&tx.stage().unwrap()).unwrap();
    }
    let database = DatabaseSnapshot::new(vec![rtdb_fold_persisted::read::over_bare_snapshot(state.value().snapshot())], Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), rtdb_query::open_source);
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
    QueryContext::new(catalog, memory, Timestamp(25), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions { batch_rows: 1, ..Default::default() }, &CancellationToken::new()).unwrap()
}

async fn query(context: Arc<QueryContext>, sql: &str, parameters: Vec<V>) -> Result<Vec<Vec<V>>> {
    let options = PrepareOptions { parameter_types: parameters.iter().enumerate().map(|(index, value)| (index, value.logical_type())).collect(), ..Default::default() };
    let prepared = prepare(sql, &context.catalog, &options)?;
    let baseline = context.memory.used_bytes();
    let mut cursor = PreparedQuery::from_prepared(prepared, &context.memory)?.execute(Arc::clone(&context), parameters).await?;
    let mut rows = Vec::new();
    while let Some(page) = cursor.next_batch().await? {
        for row in 0..page.as_record_batch().num_rows() {
            rows.push(page.as_record_batch().schema().fields().iter().zip(page.as_record_batch().columns()).map(|(field, array)| read_value(field, array.as_ref(), row)).collect::<Result<_>>()?);
        }
    }
    drop(cursor);
    assert_eq!(context.memory.used_bytes(), baseline);
    Ok(rows)
}

#[tokio::test]
async fn defaults_reach_nested_scans_and_explicit_extents_override_each_dimension() {
    let sql = "SETTING DEFAULT VALID_TIME TO ALL, DEFAULT SYSTEM_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.000150Z' SELECT a.v,b.v AS test_output_2 FROM foo a CROSS JOIN (SELECT v FROM foo FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.000200Z') b";
    assert_eq!(query(context(), sql, vec![]).await.unwrap(), [vec![V::Utf8("old".into()), V::Utf8("new".into())]]);
    assert!(query(context(), "SETTING DEFAULT VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.000050Z' SELECT * FROM foo", vec![]).await.unwrap().is_empty());
    assert_eq!(query(context(), "SETTING DEFAULT VALID_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.000050Z' SELECT v FROM foo FOR ALL VALID_TIME", vec![]).await.unwrap(), [vec![V::Utf8("new".into())]]);
    for extent in ["FROM TIMESTAMP '1970-01-01T00:00:00.000015Z' TO TIMESTAMP '1970-01-01T00:00:00.000020Z'", "BETWEEN TIMESTAMP '1970-01-01T00:00:00.000015Z' AND TIMESTAMP '1970-01-01T00:00:00.000020Z'"] {
        assert_eq!(query(context(), &format!("SETTING DEFAULT VALID_TIME {extent} SELECT v FROM foo"), vec![]).await.unwrap(), [vec![V::Utf8("new".into())]]);
    }
}

#[test]
fn snapshot_settings_keep_lexical_parameter_indices_and_validate_literals_at_bind() {
    let sql = "SETTING SNAPSHOT_TIME = ?, CLOCK_TIME = ? SELECT v,CURRENT_TIMESTAMP,? AS tail FROM foo FOR ALL VALID_TIME FOR SYSTEM_TIME AS OF TIMESTAMP '1970-01-01T00:00:00.000300Z'";
    assert_eq!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).unwrap()[0].parameter_count(), 3);
    let prepared = prepare(sql, &context().catalog, &PrepareOptions::default()).unwrap();
    assert_eq!(prepared.settings.snapshot_time, Some(SettingValue::Parameter { index: 0 }));
    assert_eq!(prepared.settings.clock_time, Some(SettingValue::Parameter { index: 1 }));
    assert!(prepare("SETTING SNAPSHOT_TIME=TIMESTAMP 'not-a-date' SELECT 1", &context().catalog, &PrepareOptions::default()).is_err());
    let unevaluated = prepare("SETTING CLOCK_TIME=CURRENT_TIMESTAMP SELECT 1 WHERE FALSE", &context().catalog, &PrepareOptions::default()).unwrap();
    assert!(matches!(unevaluated.settings.clock_time, Some(SettingValue::Unevaluated { .. })));
}

#[test]
fn settings_are_top_level_query_prefixes_and_all_duplicate_occurrences_are_planned() {
    for sql in [
        "SETTING CLOCK_TIME='2020-01-01Z' INSERT INTO foo (_id) VALUES (1)",
        "INSERT INTO foo (_id) SETTING CLOCK_TIME='2020-01-01Z' SELECT 1",
        "SELECT * FROM (SETTING CLOCK_TIME='2020-01-01Z' SELECT 1) x",
        "WITH x AS (SETTING CLOCK_TIME='2020-01-01Z' SELECT 1) SELECT * FROM x",
        "SELECT (SETTING CLOCK_TIME='2020-01-01Z' SELECT 1)",
        "SETTING CLOCK_TIME '2020-01-01Z' SELECT 1",
    ] {
        assert!(rtdb_sql::parse_in(sql, &rtdb_xtql::Xtql, &rtdb_budget::memory::MemoryBudget::new(1 << 24)).is_err(), "{sql}");
    }
    assert!(prepare("SETTING CLOCK_TIME=TIMESTAMP 'invalid',CLOCK_TIME='2020-01-01Z' SELECT 1", &context().catalog, &PrepareOptions::default()).is_err());
    let duplicate = prepare("SETTING CLOCK_TIME='2020-01-01Z',CLOCK_TIME='2021-01-01Z' SELECT CURRENT_TIMESTAMP", &context().catalog, &PrepareOptions::default()).unwrap();
    assert_eq!(duplicate.settings.clock_time, Some(SettingValue::Literal(V::Utf8("2021-01-01Z".into()))));
}

#[tokio::test]
async fn clock_literal_can_supply_a_calendar_date_beyond_the_microsecond_timestamp_domain() {
    let date = rtdb_storage_encoding::calendar::CivilDate::from_ymd(300_000, 1, 1).unwrap();
    let clock = rtdb_storage_encoding::sql_time::parse_sql_timestamp_instant("300000-01-01T00:00:00.000000999Z", "UTC").unwrap();
    assert_eq!(query(context().settled(rtdb_query::StatementSettings { clock: Some((clock, true)), ..Default::default() }).unwrap(), "SELECT CURRENT_DATE", vec![]).await.unwrap(), [vec![V::DateDay(date.epoch_day() as i32)]]);
    assert_eq!(query(context().settled(rtdb_query::StatementSettings { clock: Some((clock, true)), ..Default::default() }).unwrap(), "SELECT v FROM foo FOR ALL VALID_TIME FOR ALL SYSTEM_TIME", vec![]).await.unwrap().len(), 2);
}

fn prepare(sql: &str, catalog: &dyn rtdb_plan::Catalog, options: &rtdb_sql::PrepareOptions) -> rtdb_value::error::Result<rtdb_plan::PreparedStatement> {
    rtdb_sql::prepare_in(sql, &rtdb_xtql::Xtql, catalog, options, &rtdb_budget::memory::MemoryBudget::new(1 << 24))
}
