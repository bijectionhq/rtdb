//! Borrowed fields of a live batch whose puts have no Arrow arrays yet.

use rtdb_fold_persisted::live::{CompactCellRef, IndexBatch};
use rtdb_value::error::Result;

use crate::invalid;

/// Every event in compact storage is a put, in event order.
#[derive(Clone, Copy)]
pub(crate) struct CompactField<'a> {
    batch: &'a IndexBatch,
    position: Option<usize>,
}

impl<'a> CompactField<'a> {
    pub(crate) fn bind(batch: &'a IndexBatch, name: &str) -> Option<Self> {
        batch.is_compact().then(|| Self { batch, position: batch.put_types().get_index_of(name) })
    }

    pub(crate) fn cell(self, row: usize) -> Result<CompactCellRef<'a>> {
        if row >= self.batch.len() {
            return Err(invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved event exceeds its batch"));
        }
        let Some(position) = self.position else { return Ok(CompactCellRef::Null) };
        self.batch.compact_cell_at(row, position)
            .ok_or_else(|| invalid(crate::errors::EVENT_SCHEMA, "Compact put does not have its declared cell"))
    }
}

#[cfg(test)]
pub(crate) fn fixture(memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>) -> std::sync::Arc<IndexBatch> {
    use std::sync::Arc;
    use rtdb_domain::liveness::EXPIRES;
    use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
    use rtdb_storage_encoding::{
        id::TableRef, logical::{ListKind, LogicalType, ScalarType, TimeUnit}, ordered::StructFields,
        position::{TransactionKey, TxId}, value::Value,
    };
    use rtdb_value::{time::Interval, timestamp::Timestamp};
    let state = PartitionState::empty(rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys()).unwrap();
    let table = TableRef::new("public", "docs");
    let binary = LogicalType::Scalar(ScalarType::Binary);
    let fields = StructFields::from([
        ("_id".to_string(), LogicalType::Scalar(ScalarType::I64)),
        ("text".into(), LogicalType::Scalar(ScalarType::Utf8).maybe()),
        ("flag".into(), LogicalType::Scalar(ScalarType::Bool).maybe()),
        ("amount".into(), LogicalType::Scalar(ScalarType::F64).maybe()),
        ("key".into(), LogicalType::Scalar(ScalarType::FixedSizeBinary(3)).maybe()),
        (EXPIRES.into(), LogicalType::Scalar(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone: Some("UTC".into()) }).maybe()),
        ("items".into(), LogicalType::List { kind: ListKind::List, element: Box::new(binary.clone()) }.maybe()),
        ("payload".into(), binary),
    ]);
    let stage = |time| {
        let key = TransactionKey { tx_id: TxId(time), system_time: Timestamp(10 + time) };
        let mut write = TransactionBuffer::new(state.snapshot(), key, Arc::clone(memory)).unwrap();
        for id in 1..=3u8 {
            let present = |value| if id == 2 { Value::Null } else { value };
            let document = StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("text".into(), present(Value::Utf8(if id == 1 { "café".into() } else { "cane".into() }))),
                ("flag".into(), present(Value::Bool(id == 1))),
                ("amount".into(), present(Value::F64(f64::from(id) / 2.0))),
                ("key".into(), present(Value::FixedSizeBinary(vec![id; 3]))),
                (EXPIRES.into(), present(Value::instant(100 + i64::from(id), TimeUnit::Microsecond, "UTC"))),
                ("items".into(), present(Value::list(vec![Value::Binary(vec![id]), Value::Binary(vec![])]))),
                ("payload".into(), Value::Binary(vec![id; 8192])),
            ]);
            write.put_ref(&table, document, Interval::ALL).unwrap();
        }
        write.declare_document_types(&table, &fields).unwrap();
        write.stage().unwrap()
    };
    state.apply(&stage(0)).unwrap();
    let second = stage(1);
    let batch = Arc::clone(second.tables()[&table].batch().unwrap());
    assert!(batch.is_compact() && batch.resident_view().is_none());
    batch
}
