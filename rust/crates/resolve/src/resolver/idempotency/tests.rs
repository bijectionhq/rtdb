use std::sync::Arc;

use rtdb_unit_store::cache::BufferPool;
use rtdb_query::QueryOptions;
use rtdb_testkit::snapshot::over_bare_snapshot;
use {rtdb_value::{time::Interval, ordered::StructFields}, rtdb_budget::memory::MemoryBudget, rtdb_tx::transaction_api::submission::SubmitOptions};
use tokio_util::sync::CancellationToken;

use super::*;
use super::super::{OpenTransaction, tests::NoRoleChecks};

#[tokio::test]
async fn receipt_retention_without_receipt_tables_skips_and_sees_what_the_transaction_snapshot_sees() -> Result<()> {
    let memory = MemoryBudget::new(1 << 26);
    let context = ResolveContext {
        footprint_grants: Default::default(), decision_clock: None, write_event_origins: false,
        owned_witness_scope: None, database: "xtdb".into(),
        storage: Arc::new(BufferPool::new(Arc::new(rtdb_testkit::memory_store::MemoryStore::default()), 1 << 20, &rtdb_testkit::TestHostClock)),
        memory: Arc::clone(&memory), query_options: QueryOptions::default(),
        indexes: Default::default(),cancellation: CancellationToken::new(),
        default_tz: "UTC".into(), authorization: Arc::new(NoRoleChecks),
        execution_observer: None, tracer: None,
    };
    let key = TransactionKey { tx_id: TxId(64), system_time: Timestamp(10) };
    let items = TableRef::new("public", "items");
    let receipts = receipts_table();
    let tables = [
        items.clone(), receipts.clone(), rtdb_tx::bounded_retry::bounded_receipts_table(),
        rtdb_tx::replay_submission::replay_table(), TableRef::new("xt", rtdb_format::transaction_metadata::PLACED_ATTEMPT_OUTCOME_TABLE),
    ];
    let base = rtdb_fold_persisted::PartitionState::empty(Default::default(), rtdb_testkit::keys::lineage_keys())?;
    let options = SubmitOptions::default();
    let mut tx = OpenTransaction::new(over_bare_snapshot(base.snapshot()), key, &options, &context)?;
    tx.writes.buffer.put(items.clone(), StructFields::from([("_id".into(), Value::I64(1))]), Interval::new(Timestamp(10), Timestamp::MAX)?)?;
    for table in &tables { assert_eq!(tx.writes.buffer.contains_table(table), tx.writes.snapshot()?.contains_table(table), "{table:?}"); }
    assert!(tx.writes.buffer.contains_table(&items) && !tx.writes.buffer.contains_table(&receipts));

    let decision = tx.decision;
    let clock = tx.receipts().observe_retention_clock(Timestamp(10), None, decision).await?;
    tx.receipts().retire_expired_receipts(clock).await?;
    tx.receipts().retire_placed_outcomes(clock).await?;
    assert!(tables[1..].iter().all(|table| !tx.writes.buffer.has_pending_table(table)));

    tx.writes.buffer.put(receipts.clone(), StructFields::from([("_id".into(), Value::Utf8("0/key".into()))]), Interval::new(Timestamp(0), Timestamp(5))?)?;
    for table in &tables { assert_eq!(tx.writes.buffer.contains_table(table), tx.writes.snapshot()?.contains_table(table), "{table:?}"); }
    tx.receipts().retire_expired_receipts(clock).await?;
    Ok(())
}
