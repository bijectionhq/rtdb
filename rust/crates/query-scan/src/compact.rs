//! Borrowed fields of a live batch whose puts have no Arrow arrays yet.

use std::sync::Arc;

use arrow_schema::{DataType, Field, TimeUnit};
use rtdb_budget::{credit::Credit, memory::MemoryBudget};
use rtdb_columnar::{
    Cells, FundedBinaryBuilder, FundedBooleanBuilder, FundedColumn, FundedColumnBuilder,
    FundedFixedSizeBinaryBuilder, FundedFloat64Builder, FundedInt64Builder,
    FundedList32Builder, FundedNullBuilder, FundedStringBuilder, FundedTimestampMicrosecondBuilder,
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
            let mut output = FundedList32Builder::with_capacity(&credit, Arc::clone(item), FundedNullBuilder::new(), rows)?;
            for cell in cells {
                match cell? {
                    CompactCellRef::Null if field.is_nullable() => output.append_null()?,
                    CompactCellRef::BinaryList(items) | CompactCellRef::BinarySet(items) if items.is_empty() => output.append(true)?,
                    _ => return Err(wrong_type()),
                }
            }
            output.finish()
        }
        DataType::List(item) if item.data_type() == &DataType::Binary => {
            let mut output = FundedList32Builder::with_capacity(&credit, Arc::clone(item), FundedBinaryBuilder::new(&credit), rows)?;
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
            let items = if id == 3 { vec![] } else { vec![Value::Binary(vec![id]), Value::Binary(vec![])] };
            let document = StructFields::from([
                ("_id".into(), Value::I64(i64::from(id))),
                ("text".into(), present(Value::Utf8(if id == 1 { "café".into() } else { "cane".into() }))),
                ("flag".into(), present(Value::Bool(id == 1))),
                ("amount".into(), present(Value::F64(f64::from(id) / 2.0))),
                ("key".into(), present(Value::FixedSizeBinary(vec![id; 3]))),
                (EXPIRES.into(), present(Value::instant(100 + i64::from(id), TimeUnit::Microsecond, "UTC"))),
                ("items".into(), present(Value::list(items))),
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

#[test]
fn empty_lists_fund_offsets_before_visiting_cells_and_distinguish_nulls() {
    use arrow_array::{Array, ListArray};

    let batch = fixture(&MemoryBudget::new(1 << 22));
    let source = CompactField::bind(&batch, "items").unwrap();
    let field = Field::new("items", DataType::List(Arc::new(Field::new("item", DataType::Null, true))), true);
    let rows = 1024;
    let bytes = (rows + 1) * size_of::<i32>();
    let short = MemoryBudget::new(bytes - 1);
    let cells = (0..rows).inspect(|_| panic!("offsets must be admitted first")).map(|_| source.cell(2));
    assert!(matches!(build(&field, cells, &short), Err(error) if error.is_memory_exhausted()));
    assert_eq!(short.used_bytes(), 0);

    let exact = MemoryBudget::new(bytes);
    let column = build(&field, (0..rows).map(|_| source.cell(2)), &exact).unwrap();
    assert_eq!(exact.used_bytes(), bytes);
    assert_eq!(column.array().len(), rows);
    assert!(column.array().nulls().is_none());
    let borrowed = column.array().slice(1, 2);
    drop(column);
    assert_eq!(exact.used_bytes(), bytes);
    drop(borrowed);
    assert_eq!(exact.used_bytes(), 0);

    let column = build(&field, [2, 1, 2].into_iter().map(|row| source.cell(row)), &exact).unwrap();
    let lists = column.array().as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(lists.data_type(), field.data_type());
    assert_eq!(lists.value_offsets(), &[0, 0, 0, 0]);
    assert!(lists.is_valid(0) && lists.is_null(1) && lists.is_valid(2));
    assert!(lists.values().is_empty());
    drop(column);
    assert!(build(&field, std::iter::once(source.cell(0)), &exact).is_err());
    assert!(build(&field.with_nullable(false), std::iter::once(source.cell(1)), &exact).is_err());
    assert!(batch.resident_view().is_none());
    assert_eq!(exact.used_bytes(), 0);
}
