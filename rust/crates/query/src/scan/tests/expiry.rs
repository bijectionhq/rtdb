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
use {rtdb_storage_encoding::{id::TableRef, logical::TimeUnit, ordered::StructFields, value::Value}, rtdb_value::{time::Interval, timestamp::Timestamp}};

use super::{ScanCursor, descriptor_scan};

fn instant(micros: i64) -> Value {
    Value::instant(micros, TimeUnit::Microsecond, "UTC")
}

fn at(micros: i64) -> TemporalFilter { TemporalFilter::At(Box::new(Expr::Literal(instant(micros)))) }

fn iid(row: i64) -> Iid { Iid([row as u8 * 0x20; 16]) }

/// Rows 1 to 3 written at 100: one without a lifetime, one ending at 150 and one ending at 200. Row 4, written at 200,
/// carries the head to the instant row 3 ends at.
fn lifetimes() -> (Snapshot, TableRef) {
    let state = PartitionState::empty(TrieConfig::new(1, 1).unwrap(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    for (tx, system_time, rows) in [(0, 100, vec![(1, None), (2, Some(150)), (3, Some(200))]), (1, 200, vec![(4, None)])] {
        let key = TransactionKey { tx_id: TxId(tx), system_time: Timestamp(system_time) };
        let mut write = TransactionBuffer::new(state.value().snapshot(), key, MemoryBudget::new(1 << 20)).unwrap();
        for (row, expires) in rows {
            let mut cells = StructFields::from([("_id".into(), Value::I64(row)), ("v".into(), Value::I64(row))]);
            if let Some(expires) = expires { cells.insert("_expires".into(), instant(expires)); }
            write.append(table.clone(), StoredEvent {
                position: None, origin: None, commit_position: 0, entity_key: None, iid: iid(row),
                system_from: key.system_time, valid_time: Interval::ALL, operation: StoredOperation::Put(cells), recency: None,
            }).unwrap();
        }
        state.apply(&write.stage().unwrap()).unwrap();
    }
    (state.value().snapshot(), table)
}

/// The rows a scan of `v` over `system_time` yields, reading only `points` where it names some.
async fn rows(system_time: TemporalFilter, points: &[i64], includes_expired: bool) -> Vec<i64> {
    let (snapshot, table) = lifetimes();
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let (mut scan, execution, _) = descriptor_scan(snapshot, table, storage);
    (scan.valid_time, scan.system_time, scan.includes_expired) = (at(150), system_time, includes_expired);
    if !points.is_empty() { scan.access.restrict(points.iter().copied().map(iid).collect()); }
    let mut cursor = ScanCursor::open(scan, execution, None).await.unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch().await.unwrap() {
        for row in 0..batch.len {
            let Value::I64(value) = batch.columns[0].value(row).unwrap() else { panic!("Expected an integer") };
            rows.push(value);
        }
    }
    rows.sort_unstable();
    rows
}

/// The scan yields no `_expires`, so the column is read only to judge the row.
#[tokio::test]
async fn a_scan_judges_expiry_at_the_last_instant_of_its_system_window() {
    for (system_time, expected) in [
        (TemporalFilter::Default, vec![1, 4]),
        (at(200), vec![1, 4]),
        (at(199), vec![1, 3]),
        (at(150), vec![1, 3]),
        (at(149), vec![1, 2, 3]),
        (TemporalFilter::All, vec![1, 4]),
    ] {
        assert_eq!(rows(system_time.clone(), &[], false).await, expected, "{system_time:?}");
    }
}

#[tokio::test]
async fn a_point_read_drops_a_row_expired_at_its_instant() {
    for (system_time, point, expected) in [
        (at(149), 2, vec![2]), (at(150), 2, vec![]), (at(199), 3, vec![3]), (at(200), 3, vec![]), (at(200), 1, vec![1]),
    ] {
        assert_eq!(rows(system_time.clone(), &[point], false).await, expected, "{system_time:?} {point}");
    }
}

#[tokio::test]
async fn a_scan_that_includes_expired_rows_yields_each_of_them() {
    assert_eq!(rows(TemporalFilter::All, &[], true).await, [1, 2, 3, 4]);
    assert_eq!(rows(at(200), &[2], true).await, [2]);
}
