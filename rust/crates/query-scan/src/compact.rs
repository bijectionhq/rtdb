//! Borrowed fields of a live batch whose puts have no Arrow arrays yet.

use std::sync::Arc;

use arrow_schema::{DataType, Field, TimeUnit};
use rtdb_budget::{credit::Credit, memory::MemoryBudget};
use rtdb_columnar::{
    Cells, FundedBinaryBuilder, FundedBooleanBuilder, FundedColumn, FundedColumnBuilder,
    FundedFixedSizeBinaryBuilder, FundedFloat64Builder, FundedInt64Builder,
    FundedList32Builder, FundedStringBuilder, FundedTimestampMicrosecondBuilder,
    FundedUInt64Builder, Raw,
};
use rtdb_fold_persisted::live::{CompactCellRef, IndexBatch};
use rtdb_storage_encoding::logical::LogicalType;
use rtdb_value::error::{Anomaly, Result};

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

    pub(crate) fn logical(self) -> Option<&'a LogicalType> {
        self.batch.put_field_type(self.position?)
    }

    pub(crate) fn cell(self, row: usize) -> Result<CompactCellRef<'a>> {
        if !crate::projection::within_batch(row, self.batch.len()) {
            return Err(invalid(rtdb_columnar::errors::COLUMN_GATHER, "Resolved event exceeds its batch"));
        }
        let Some(position) = self.position else { return Ok(CompactCellRef::Null) };
        self.batch.compact_cell_at(row, position)
            .ok_or_else(|| invalid(crate::errors::EVENT_SCHEMA, "Compact put does not have its declared cell"))
    }
}

fn wrong_type() -> Anomaly { invalid(crate::errors::EVENT_SCHEMA, "Compact cell differs from its stored Arrow field") }

/// One bound source of a scalar projection over a mixture of live and Arrow batches.
pub(crate) enum Input<'a> {
    Compact(CompactField<'a>),
    Arrow { values: Cells<'a>, timezone: Option<&'a str> },
}

impl<'a> Input<'a> {
    pub(crate) fn arrow(array: &'a dyn arrow_array::Array) -> Result<Option<Self>> {
        let timezone = match array.data_type() {
            DataType::Timestamp(TimeUnit::Microsecond, zone) => zone.as_deref(),
            _ => None,
        };
        Ok(Cells::open(array)?.map(|values| Self::Arrow { values, timezone }))
    }

    pub(crate) fn cell(&self, row: usize) -> Result<CompactCellRef<'a>> {
        match self {
            Self::Compact(input) => input.cell(row),
            Self::Arrow { values, timezone } => Ok(match values.get(row)? {
                None => CompactCellRef::Null,
                Some(Raw::Bool(x)) => CompactCellRef::Bool(x),
                Some(Raw::I64(x)) => CompactCellRef::I64(x),
                Some(Raw::U64(x)) => CompactCellRef::U64(x),
                Some(Raw::F64(x)) => CompactCellRef::F64(x),
                Some(Raw::Count64(value)) => CompactCellRef::Timestamp { value, timezone: *timezone },
                Some(Raw::Text(x)) => CompactCellRef::Utf8(x),
                Some(Raw::Bytes(x)) => CompactCellRef::Binary(x),
                Some(Raw::Fixed(x)) => CompactCellRef::FixedSizeBinary(x),
                _ => return Err(wrong_type()),
            }),
        }
    }
}

/// Fill one final array in selection order, borrowing the backing bytes until they enter the output.
pub(crate) fn build<'a>(
    field: &Field, cells: impl ExactSizeIterator<Item = Result<CompactCellRef<'a>>>, memory: &Arc<MemoryBudget>,
) -> Result<FundedColumn> {
    let credit = Credit::with_chunk(memory, 0);
    let rows = cells.len();
    macro_rules! scalar {
        ($builder:expr, $cell:pat => $value:expr) => {{
            let mut output = $builder;
            for cell in cells {
                match cell? {
                    $cell => output.append_value($value)?,
                    CompactCellRef::Null if field.is_nullable() => output.append_null()?,
                    _ => return Err(wrong_type()),
                }
            }
            output.finish()
        }};
    }
    match field.data_type() {
        DataType::Boolean => scalar!(FundedBooleanBuilder::with_capacity(&credit, rows)?, CompactCellRef::Bool(x) => x),
        DataType::Int64 => scalar!(FundedInt64Builder::with_capacity(&credit, rows)?, CompactCellRef::I64(x) => x),
        DataType::UInt64 => scalar!(FundedUInt64Builder::with_capacity(&credit, rows)?, CompactCellRef::U64(x) => x),
        DataType::Float64 => scalar!(FundedFloat64Builder::with_capacity(&credit, rows)?, CompactCellRef::F64(x) => x),
        DataType::Timestamp(TimeUnit::Microsecond, _) => scalar!(
            FundedTimestampMicrosecondBuilder::with_capacity(&credit, rows)?.with_data_type(field.data_type().clone()),
            CompactCellRef::Timestamp { value, .. } => value
        ),
        DataType::Binary => scalar!(FundedBinaryBuilder::with_capacity(&credit, rows, 0)?, CompactCellRef::Binary(x) => x),
        DataType::Utf8 => scalar!(FundedStringBuilder::with_capacity(&credit, rows, 0)?, CompactCellRef::Utf8(x) => x),
        DataType::FixedSizeBinary(width) => scalar!(
            FundedFixedSizeBinaryBuilder::with_capacity(&credit, rows, *width)?, CompactCellRef::FixedSizeBinary(x) => x
        ),
        DataType::List(item) if item.data_type() == &DataType::Null => {
            use arrow_array::Array as _;
            let mut nulls = field.is_nullable().then(|| arrow_buffer::NullBufferBuilder::new(rows));
            for cell in cells {
                match cell? {
                    CompactCellRef::Null if field.is_nullable() => {
                        if let Some(builder) = nulls.as_mut() { builder.append_null(); }
                    }
                    CompactCellRef::BinaryList(items) | CompactCellRef::BinarySet(items) if items.is_empty() => {
                        if let Some(builder) = nulls.as_mut() { builder.append_non_null(); }
                    }
                    _ => return Err(wrong_type()),
                }
            }
            let offsets = arrow_buffer::OffsetBuffer::from_lengths(std::iter::repeat_n(0, rows));
            let null_buf = nulls.and_then(|mut b| b.finish());
            let list = arrow_array::ListArray::new(
                Arc::clone(item), offsets, Arc::new(arrow_array::NullArray::new(0)), null_buf,
            );
            let charge = memory.reserve(list.get_array_memory_size().max(64))?;
            FundedColumn::admit_transport(Arc::new(list), charge, None)
        }
        DataType::List(item) if item.data_type() == &DataType::Binary => {
            let mut output = FundedList32Builder::new(&credit, Arc::clone(item), FundedBinaryBuilder::new(&credit));
            for cell in cells {
                match cell? {
                    CompactCellRef::Null if field.is_nullable() => { output.append_null()?; continue; }
                    CompactCellRef::BinaryList(items) | CompactCellRef::BinarySet(items) => {
                        for item in items.iter() { output.values().append_value(item)?; }
                    }
                    _ => return Err(wrong_type()),
                }
                output.append(true)?;
            }
            output.finish()
        }
        _ => Err(wrong_type()),
    }
}

#[cfg(test)]
pub(crate) fn fixture(memory: &Arc<MemoryBudget>) -> Arc<IndexBatch> {
    use rtdb_domain::liveness::EXPIRES;
    use rtdb_fold_persisted::{PartitionState, live::TransactionBuffer};
    use rtdb_storage_encoding::{
        id::TableRef, logical::{ListKind, ScalarType, TimeUnit}, ordered::StructFields,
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
        ("tags".into(), LogicalType::List { kind: ListKind::Set, element: Box::new(binary.clone()) }.maybe()),
        ("payload".into(), binary),
    ]);
    let stage = |time| {
        let key = TransactionKey { tx_id: TxId(time), system_time: Timestamp(10 + time) };
        let mut write = TransactionBuffer::new(state.snapshot(), key, Arc::clone(memory)).unwrap();
        for id in 1..=3u8 {
            let present = |value| if id == 2 { Value::Null } else { value };
            let tags = (0..id * 4).map(|i| Value::Binary(vec![3 - i % 3]));
            let tags = if time == 0 { Value::set(tags.collect()) } else { Value::list(tags.collect()) };
            let document = StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("text".into(), present(Value::Utf8(if id == 1 { "café".into() } else { "cane".into() }))),
                ("flag".into(), present(Value::Bool(id == 1))),
                ("amount".into(), present(Value::F64(f64::from(id) / 2.0))),
                ("key".into(), present(Value::FixedSizeBinary(vec![id; 3]))),
                (EXPIRES.into(), present(Value::instant(100 + i64::from(id), TimeUnit::Microsecond, "UTC"))),
                ("items".into(), present(Value::list(vec![Value::Binary(vec![id]), Value::Binary(vec![])]))),
                ("tags".into(), present(tags)),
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
