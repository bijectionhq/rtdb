use std::{collections::BTreeMap, sync::Arc};
use rtdb_budget::memory::MemoryBudget;
use rtdb_session::PreparedSql;
use rtdb_query::{CatalogSnapshot, MemoryDatabase, QueryContext, QueryOptions};
use rtdb_tx_contract::values::{SqlArguments, TxOp};
use rtdb_storage_encoding::position::{TransactionKey, TxId};
use {rtdb_storage_encoding::{id::TableRef, ordered::StructFields, value::Value}, rtdb_value::{time::Interval, timestamp::Timestamp}};
use tokio_util::sync::CancellationToken;

#[test]
fn prepared_dml_exposes_returning_schema_and_arguments_and_retains_full_sql() {
    let memory = MemoryBudget::new(1 << 25);
    let fixture = MemoryDatabase::default();
    let fixture_memory = MemoryBudget::new(1 << 25);
    fixture.put(
        TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) },
        TableRef::new("public", "docs"),
        StructFields::from([("_id".into(), Value::I64(1)), ("value".into(), Value::I64(5))]),
        Interval::from_micros(0, i64::MAX).unwrap(),
        &fixture_memory,
    );
    let database = fixture.snapshot(rtdb_effects::system::monotonic());
    let catalog = CatalogSnapshot::new("rtdb", BTreeMap::from([("rtdb".into(), database)])).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&memory), Timestamp(2), "UTC", rtdb_domain::scope::ScopeFilter::Database, QueryOptions::default(), &CancellationToken::new()).unwrap();
    for (sql, values) in [
        ("UPDATE docs SET value=? WHERE _id=? RETURNING value,?", vec![Value::I64(7), Value::I64(1), Value::I64(9)]),
        ("INSERT INTO docs RECORDS {_id:2} RETURNING _id", vec![]),
    ] {
        let prepared = PreparedSql::prepare(sql, &context, Default::default()).unwrap();
        assert!(prepared.is_dml());
        assert!(prepared.prepared_schema().is_some());
        assert_eq!(prepared.parameter_count(), values.len());
        let arguments = if values.is_empty() { None } else { Some(SqlArguments::from_rows(vec![values], &memory).unwrap()) };
        let TxOp::Sql { sql: retained, .. } = TxOp::from(prepared.dml_operation(arguments.map(Into::into), "UTC").unwrap()) else { panic!("Expected SQL operation") };
        assert_eq!(retained, sql);
    }
    assert_eq!(memory.used_bytes(), 0);
}
