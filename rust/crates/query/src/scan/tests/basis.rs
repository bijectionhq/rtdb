
use super::{ScanCursor, bounds, descriptor_scan, live_table_with_values};

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_persisted::PartitionState;
use rtdb_fold_persisted::live::TransactionBuffer;
use rtdb_fold_persisted::snapshot::Snapshot;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_format::trie::TrieConfig;
use rtdb_plan::{Expr, TemporalFilter};
use rtdb_unit_store::cache::BufferPool;
use rtdb_storage_encoding::{id::Iid, position::{TransactionKey, TxId}};
use {rtdb_value::{
    error::Result,
    time::Interval,
    timestamp::Timestamp,
}, rtdb_storage_encoding::{
    id::TableRef,
    logical::TimeUnit,
    ordered::StructFields,
    value::Value,
}};

fn at(micros: i64) -> Expr {
    Expr::Literal(Value::instant(micros, TimeUnit::Microsecond, "UTC"))
}

#[tokio::test]
async fn scan_bounds_clamp_future_selectors_to_the_exact_cut() -> Result<()> {
    let (state, table, _) = live_table_with_values([Value::I64(1)]);
    let snapshot = state.snapshot();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(snapshot.clone(), table, storage);
    let cut = snapshot.tx_basis().unwrap().system_time;
    for selection in [
        TemporalFilter::Default,
        TemporalFilter::At(Box::new(at(300))),
        TemporalFilter::FromTo {
            from: Box::new(at(200)),
            to: Box::new(at(300)),
        },
        TemporalFilter::Between {
            from: Box::new(at(200)),
            to: Box::new(at(300)),
        },
    ] {
        scan.system_time = selection;
        assert_eq!(
            bounds(&scan, &snapshot, &execution).await?.system_time,
            Interval::at(cut)?
        );
    }
    scan.system_time = TemporalFilter::All;
    assert_eq!(
        bounds(&scan, &snapshot, &execution).await?.system_time,
        Interval::new(Timestamp::MIN, cut.next()?)?
    );
    let upper = cut.next()?;
    scan.system_time = TemporalFilter::Between { from: Box::new(at(300)), to: Box::new(at(200)) };
    assert_eq!(bounds(&scan, &snapshot, &execution).await?.system_time, Interval::new(upper, upper)?);
    scan.system_time = TemporalFilter::At(Box::new(at(i64::MAX)));
    assert_eq!(bounds(&scan, &snapshot, &execution).await.unwrap_err().code.name, "rtdb.value/time-overflow");
    let uncapped = snapshot.with_system_time_cap(None)?;
    scan.system_time = TemporalFilter::Default;
    assert_eq!(
        bounds(&scan, &uncapped, &execution).await?.system_time,
        Interval::at(cut)?
    );
    Ok(())
}

/// One row with `v` 1 from 100 and `v` 2 from 200, both versions stored.
fn replaced_row() -> (Snapshot, TableRef) {
    let state = PartitionState::empty(TrieConfig::new(1, 1).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    for (tx, system_time, value) in [(0, 100, 1), (1, 200, 2)] {
        let key = TransactionKey { tx_id: TxId(tx), system_time: Timestamp(system_time) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 20)).unwrap();
        write.append(table.clone(), StoredEvent {
            position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([0x20; 16]),
            system_from: key.system_time, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([("_id".into(), Value::I64(1)), ("v".into(), Value::I64(value))])),
        }).unwrap();
        state.apply(&write.stage().unwrap()).unwrap();
    }
    (state.value().snapshot(), table)
}

/// Every version is stored in each case. What a query of all system time reads differs by the floor alone.
#[tokio::test]
async fn a_stored_version_that_ended_below_the_floor_is_not_read() -> Result<()> {
    async fn read(floor: i64, system_time: TemporalFilter, erases: bool) -> Result<Vec<i64>> {
        let (snapshot, table) = replaced_row();
        let snapshot = snapshot.with_read_floor(Timestamp(floor));
        let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let (mut scan, execution, _) = descriptor_scan(snapshot, table, storage);
        (scan.system_time, scan.includes_expired) = (system_time, erases);
        let mut cursor = ScanCursor::open(scan, execution, None).await?;
        let mut rows = Vec::new();
        while let Some(batch) = cursor.next_batch().await? {
            for row in 0..batch.len {
                let Value::I64(value) = batch.columns[0].value(row)? else { panic!("Expected an integer") };
                rows.push(value);
            }
        }
        rows.sort_unstable();
        Ok(rows)
    }
    assert_eq!(read(100, TemporalFilter::All, false).await?, [1, 2], "the floor keeps the version in force at it");
    assert_eq!(read(199, TemporalFilter::All, false).await?, [1, 2]);
    assert_eq!(read(200, TemporalFilter::All, false).await?, [2], "the first version ended at the floor");
    assert_eq!(read(200, TemporalFilter::FromTo { from: Box::new(at(100)), to: Box::new(at(300)) }, false).await?, [2]);
    assert_eq!(read(200, TemporalFilter::Between { from: Box::new(at(100)), to: Box::new(at(200)) }, false).await?, [2]);
    assert_eq!(read(200, TemporalFilter::At(Box::new(at(200))), false).await?, [2]);
    assert_eq!(read(200, TemporalFilter::All, true).await?, [1, 2], "an erase reaches every stored version");
    for below in [TemporalFilter::At(Box::new(at(150))), TemporalFilter::FromTo { from: Box::new(at(100)), to: Box::new(at(200)) }] {
        let refused = read(200, below, false).await.unwrap_err();
        assert_eq!(refused.code.name, rtdb_value::error::HISTORY_WINDOW);
        assert_eq!(refused.context["earliest-system-time"], 200);
    }
    Ok(())
}
