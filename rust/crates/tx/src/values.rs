use rtdb_value::ordered::StructFields;
use std::{borrow::Cow, ops::Deref, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, StructArray};
#[cfg(test)]
use arrow_array::{ListArray, cast::AsArray};
use arrow_schema::{DataType, Field, Fields, Schema, SchemaRef};
use rtdb_budget::allocation::allocation_overflow as overflow;
use rtdb_columnar::{FundedBatch, from_field};
use rtdb_columnar::documents::{ArrowDocuments, Documents, plain_scalar_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, id::{EntityId, TableRef}, logical::LogicalType, timestamp::Timestamp, value::Value};

pub mod arguments;

#[test]
fn temporal_ingest_preserves_arrow_layout_and_document_values() {
    use rtdb_value::logical::TimeUnit;
    use arrow_schema::Field;

    let memory = MemoryBudget::new(1 << 24);
    let docs = vec![
        StructFields::from([
            ("_id".into(), Value::I64(1)),
            ("day".into(), Value::DateDay(2)),
            ("millis".into(), Value::DateMilli(-86_400_001)),
            ("time".into(), Value::Time { value: 3, unit: TimeUnit::Microsecond, bit_width: 64 }),
            ("duration".into(), Value::Duration { value: 4, unit: TimeUnit::Nanosecond }),
        ]),
        StructFields::from([("_id".into(), Value::I64(2))]),
    ];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
        Arc::new(arrow_array::Date32Array::from(vec![Some(2), None])),
        Arc::new(arrow_array::Date64Array::from(vec![Some(-86_400_001), None])),
        Arc::new(arrow_array::Time64MicrosecondArray::from(vec![Some(3), None])),
        Arc::new(arrow_array::DurationNanosecondArray::from(vec![Some(4), None])),
    ];
    let fields = docs[0].keys().zip(&columns).map(|(name, column)| {
        Field::new(name, column.data_type().clone(), name != "_id")
    }).collect::<Vec<_>>();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
    let documents = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap().expect("temporal Arrow admission");
    let table = TableRef::new("public", "docs");
    let arrow = TxOp::PutArrowDocs { table: table.clone(), documents };
    let rows = TxOp::PutDocs { table, documents: Documents::new(docs, &memory).unwrap(), valid_from: None, valid_to: None };
    let (TxOp::PutArrowDocs { documents: arrow, .. }, TxOp::PutDocs { documents: rows, .. }) = (arrow, rows) else { unreachable!() };
    assert_eq!(arrow.to_rows(true, &memory).unwrap().rows(), rows.rows());
}

#[test]
fn scalar_ingest_batches_read_back_as_their_rows() {
    use arrow_array::{BooleanArray, Int64Array, StringArray, UInt64Array};
    use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};
    use arrow_schema::Field;

    let memory = MemoryBudget::new(1 << 24);
    let fields = vec![
        Field::new("_id", DataType::UInt64, false),
        Field::new("flag", DataType::Boolean, false),
        Field::new("number", DataType::Int64, true),
        Field::new("text", DataType::Utf8, false),
    ];
    let flags = BooleanArray::new(BooleanBuffer::new(Buffer::from_vec(vec![0xff_u8]), 0, 3), None);
    let validity = NullBuffer::new(BooleanBuffer::new(Buffer::from_vec(vec![0xfb_u8]), 0, 3));
    let numbers = Int64Array::new(ScalarBuffer::from(vec![8, 17, 999]), Some(validity));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(UInt64Array::from(vec![0, u64::MAX, 2])),
        Arc::new(flags),
        Arc::new(numbers),
        Arc::new(StringArray::from(vec!["prefix", "left", "right"])),
    ];
    let batch = FundedBatch::admit_raw(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap().slice(1, 2), &memory).unwrap();
    let docs = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap().unwrap();
    let rows = (0..batch.as_record_batch().num_rows()).map(|row| {
        batch.as_record_batch().schema_ref().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, column)| {
            let value = rtdb_columnar::read_execution_value(field, column.as_ref(), row).unwrap();
            (field.name().clone(), value)
        }).collect()
    }).collect();
    let table = TableRef::new("public", "docs");
    let row_operation = TxOp::PutDocs { table: table.clone(), documents: Documents::new(rows, &memory).unwrap(), valid_from: None, valid_to: None };
    let arrow_operation = TxOp::PutArrowDocs { table, documents: docs };
    let (TxOp::PutArrowDocs { documents: arrow, .. }, TxOp::PutDocs { documents: rows, .. }) = (arrow_operation, row_operation) else { unreachable!() };
    assert_eq!(arrow.to_rows(false, &memory).unwrap().rows(), rows.rows());

    let null_first = FundedBatch::admit_raw(batch.as_record_batch().slice(1, 1), &memory).unwrap();
    let null_first = ArrowDocuments::from_ingest_batch(&null_first, &memory).unwrap().unwrap();
    assert_eq!(null_first.array().column_by_name("number").unwrap().data_type(), &DataType::Null);
}

#[test]
fn bulk_argument_pages_keep_source_order_and_canonicalize_leading_nulls() {
    use arrow_array::{Int64Array, StringArray, types::Int64Type};
    use arrow_schema::Field;

    let memory = MemoryBudget::new(1 << 24);
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, true),
    ]));
    let page = |id, payload: Option<&str>| {
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(StringArray::from(vec![payload])),
        ];
        FundedBatch::admit_raw(RecordBatch::try_new(Arc::clone(&schema), arrays).unwrap(), &memory).unwrap()
    };
    let mut args = SqlArguments::from_arrow(page(7, None), &memory).unwrap();
    args.append(SqlArguments::from_arrow(page(3, Some("next")), &memory).unwrap()).unwrap();
    let docs = args.ingest_documents(&memory).unwrap().unwrap();
    let ids = docs.array().column_by_name("_id").unwrap().as_primitive::<Int64Type>();
    assert_eq!(ids.values().as_ref(), &[7, 3]);
    let payload = docs.array().column_by_name("payload").unwrap().as_string::<i32>();
    assert!(payload.is_null(0));
    assert_eq!(payload.value(1), "next");
}

#[test]
fn nested_ingest_reserves_child_positions_before_gathering() {
    use arrow_array::Int64Array;
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_schema::Field;

    let count = 1 << 16;
    let children = StructArray::try_new_with_length(Fields::empty(), Vec::new(), None, count).unwrap();
    let list = ListArray::new(Arc::new(Field::new("item", children.data_type().clone(), false)),
        OffsetBuffer::new(ScalarBuffer::from(vec![0i32, count as i32])), Arc::new(children), None);
    let schema = Arc::new(Schema::new(vec![Field::new("_id", DataType::Int64, false), Field::new("items", list.data_type().clone(), false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1])), Arc::new(list)]).unwrap();
    let source = MemoryBudget::new(1 << 24);
    let batch = FundedBatch::admit_raw(batch, &source).unwrap();
    let constrained = MemoryBudget::new(1 << 20);
    let error = ArrowDocuments::from_ingest_batch(&batch, &constrained).unwrap_err();
    assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
    assert_eq!(constrained.used_bytes(), 0);
}

#[test]
fn nested_ingest_does_not_charge_the_unselected_list_prefix() {
    use arrow_array::Int64Array;
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_schema::Field;

    let prefix = 1 << 20;
    let source = MemoryBudget::new(1 << 25);
    let memory = MemoryBudget::new(1 << 20);
    let list = ListArray::new(Arc::new(Field::new("item", DataType::Int64, false)),
        OffsetBuffer::new(ScalarBuffer::from(vec![prefix, prefix + 1])),
        Arc::new(Int64Array::from(vec![7; prefix as usize + 1])), None);
    let schema = Arc::new(Schema::new(vec![Field::new("_id", DataType::Int64, false), Field::new("items", list.data_type().clone(), false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![1])), Arc::new(list)]).unwrap();
    let batch = FundedBatch::admit_raw(batch, &source).unwrap();
    let output = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap().expect("Expected the selected list");
    assert_eq!(output.array().column(1).as_list::<i32>().values().len(), 1);
}

#[test]
fn nested_ingest_compacts_list_offsets_and_reads_back_as_its_rows() {
    use arrow_array::{BooleanArray, FixedSizeListArray, Int64Array, UInt64Array};
    use arrow_buffer::{BooleanBuffer, Buffer, OffsetBuffer, ScalarBuffer};
    use arrow_schema::Field;

    let memory = MemoryBudget::new(1 << 24);
    let list = ListArray::new(
        Arc::new(Field::new("item", DataType::UInt64, true)),
        OffsetBuffer::new(ScalarBuffer::from(vec![1i32, 3, 4])),
        Arc::new(UInt64Array::from(vec![0, 2, u64::MAX, 7, 99])),
        None,
    );
    let bits = BooleanBuffer::new(Buffer::from_vec(vec![0xff_u8]), 0, 4);
    let flags = FixedSizeListArray::new(
        Arc::new(Field::new("flag", DataType::Boolean, true)), 2,
        Arc::new(BooleanArray::new(bits, None)), None,
    );
    let record = StructArray::new(
        Fields::from(vec![Field::new("values", list.data_type().clone(), true), Field::new("flags", flags.data_type().clone(), true)]),
        vec![Arc::new(list), Arc::new(flags)],
        None,
    );
    let fields = vec![Field::new("_id", DataType::Int64, false), Field::new("record", record.data_type().clone(), true)];
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), vec![Arc::new(Int64Array::from(vec![1, 2])), Arc::new(record)]).unwrap();
    let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
    let docs = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap().expect("Expected compatible nested Arrow documents");
    let rows = (0..batch.as_record_batch().num_rows()).map(|row| {
        batch.as_record_batch().schema_ref().fields().iter().zip(batch.as_record_batch().columns()).map(|(field, column)| {
            (field.name().clone(), rtdb_columnar::read_execution_value(field, column.as_ref(), row).unwrap())
        }).collect()
    }).collect();
    let table = TableRef::new("public", "docs");
    let row_operation = TxOp::PutDocs { table: table.clone(), documents: Documents::new(rows, &memory).unwrap(), valid_from: None, valid_to: None };
    let arrow_operation = TxOp::PutArrowDocs { table, documents: docs };
    let (TxOp::PutArrowDocs { documents: arrow, .. }, TxOp::PutDocs { documents: rows, .. }) = (arrow_operation, row_operation) else { unreachable!() };
    assert_eq!(arrow.to_rows(false, &memory).unwrap().rows(), rows.rows());
}

#[derive(Clone, Debug)]
pub struct EntityIds { ids: Arc<Vec<EntityId>>, _reservation: Arc<MemoryReservation> }
impl EntityIds {
    pub fn new(ids: Vec<EntityId>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = ids.iter().try_fold(ids.capacity().checked_mul(std::mem::size_of::<EntityId>()).ok_or_else(overflow)?, |bytes, id| {
            if matches!(id, EntityId::Binary(_)) {
                return Err(Anomaly::invalid_entity_id("An ID must be a string, keyword, signed integer, or UUID"));
            }
            let extra = id.retained_bytes();
            bytes.checked_add(extra).ok_or_else(overflow)
        })?;
        Ok(Self { ids: Arc::new(ids), _reservation: memory.reserve(bytes.checked_add(128).ok_or_else(overflow)?)? })
    }
    pub fn ids(&self) -> &[EntityId] { &self.ids }
}

#[derive(Clone, Debug)]
enum ArgumentChunk {
    Rows { rows: Vec<Vec<Value>>, _reservation: Arc<MemoryReservation> },
    Arrow { batch: FundedBatch, types: Arc<Vec<LogicalType>>, source_layout: SourceArgumentLayout, _reservation: Arc<MemoryReservation> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SourceArgumentLayout { Uploaded, Canonical, CanonicalRow, BuiltFromRows }

impl ArgumentChunk {
    fn len(&self) -> usize {
        match self {
            Self::Rows { rows, .. } => rows.len(),
            Self::Arrow { batch, .. } => batch.as_record_batch().num_rows(),
        }
    }

    fn row(&self, index: usize, memory: &Arc<MemoryBudget>) -> Result<ArgumentRow<'_>> {
        match self {
            Self::Rows { rows, .. } => Ok(ArgumentRow::borrowed(&rows[index])),
            Self::Arrow { batch, types, .. } => {
                let batch = batch.as_record_batch();
                let schema = batch.schema_ref();
                let columns = || schema.fields().iter().zip(batch.columns());
                let base = types.len().checked_mul(std::mem::size_of::<Value>()).ok_or_else(overflow)?;
                let bound = columns().try_fold(base, |bytes, (field, column)| {
                    bytes.checked_add(rtdb_columnar::estimate_read_value_bytes(field, column.as_ref(), index)?)
                        .ok_or_else(overflow)
                })?;
                let reservation = memory.reserve(bound)?;
                let mut values = types.iter().zip(columns()).map(|(ty, (field, column))| {
                    rtdb_columnar::read_value_as(ty, field, column.as_ref(), index)
                }).collect::<Result<Vec<_>>>()?;
                values.iter_mut().try_for_each(Value::admit_object_dates)?;
                Ok(ArgumentRow { values: Cow::Owned(values), _reservation: Some(reservation) })
            }
        }
    }
}

pub struct ArgumentRow<'a> {
    values: Cow<'a, [Value]>,
    _reservation: Option<Arc<MemoryReservation>>,
}

#[derive(Clone, Copy)]
pub enum BoundArgumentRow<'a> {
    Values { values: &'a [Value], types: Option<&'a [LogicalType]> },
    Arrow { batch: &'a FundedBatch, row: usize, types: &'a [LogicalType] },
}

impl BoundArgumentRow<'_> {
    pub fn width(self) -> usize {
        match self { Self::Values { values, .. } => values.len(), Self::Arrow { batch, .. } => batch.as_record_batch().num_columns() }
    }
}

impl<'a> ArgumentRow<'a> {
    pub fn borrowed(values: &'a [Value]) -> Self {
        Self { values: Cow::Borrowed(values), _reservation: None }
    }
}

impl Deref for ArgumentRow<'_> {
    type Target = [Value];

    fn deref(&self) -> &[Value] { &self.values }
}

/// Funded logical types in the field order of one immutable Arrow argument schema.
pub struct ArrowArgumentTypes {
    schema: SchemaRef,
    types: Vec<LogicalType>,
    reservation: Arc<MemoryReservation>,
}

impl ArrowArgumentTypes {
    /// Validates readable values in structurally admitted columns before the caller copies or retains them.
    pub fn for_readable_columns(
        schema: SchemaRef, columns: &[ArrayRef], memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let invalid_layout = || Anomaly::from_code(crate::errors::ARGUMENT_SCHEMA, "Arrow argument columns must match their schema");
        if schema.fields().len() != columns.len() { return Err(invalid_layout()); }
        Self::translate(schema, memory, |index, field, logical| {
            let column = columns[index].as_ref();
            if field.data_type() != column.data_type() { return Err(invalid_layout()); }
            rtdb_columnar::validate_readable_column(field, column, logical, memory)
        })
    }

    fn translate(
        schema: SchemaRef, memory: &Arc<MemoryBudget>,
        mut validate: impl FnMut(usize, &Field, &LogicalType) -> Result<()>,
    ) -> Result<Self> {
        let reservation = memory.reserve(rtdb_columnar::ipc::schema_translation_bound(&schema)?)?;
        let mut types = Vec::with_capacity(schema.fields().len());
        for (index, field) in schema.fields().iter().enumerate() {
            let logical = from_field(field)?;
            validate(index, field, &logical)?;
            types.push(logical);
        }
        Ok(Self { schema, types, reservation })
    }
}

#[derive(Clone, Debug)]
pub struct SqlArguments {
    types: Arc<Vec<LogicalType>>,
    chunks: Arc<Vec<(usize, Arc<ArgumentChunk>)>>,
    memory: Arc<MemoryBudget>,
    schema_reservation: Arc<MemoryReservation>,
    row_count: usize,
}
impl SqlArguments {
    /// Explicit column types preserve typed nulls and the schema of an empty argument batch.
    pub fn new(types: Vec<LogicalType>, mut rows: Vec<Vec<Value>>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        for ty in &types { ty.validate()?; }
        if rows.iter().any(|row| row.len() != types.len()) { return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Argument rows have different widths")); }
        for row in &mut rows { row.iter_mut().try_for_each(Value::admit_object_dates)?; }
        let mut bytes = rows.capacity().checked_mul(std::mem::size_of::<Vec<Value>>()).ok_or_else(overflow)?;
        for row in &rows {
            bytes = bytes.checked_add(row.capacity().checked_mul(std::mem::size_of::<Value>()).ok_or_else(overflow)?).ok_or_else(overflow)?;
            for value in row { bytes = bytes.checked_add(value.retained_bytes()?).ok_or_else(overflow)?; }
        }
        let schema_reservation = memory.reserve(schema_bytes(&types)?)?;
        let row_count = rows.len();
        let chunk = Arc::new(ArgumentChunk::Rows { rows, _reservation: memory.reserve(bytes.checked_add(256).ok_or_else(overflow)?)? });
        Ok(Self { types: Arc::new(types), chunks: Arc::new(vec![(0, chunk)]), memory: Arc::clone(memory), schema_reservation, row_count })
    }
    pub fn from_arrow(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::arrow(batch, SourceArgumentLayout::Uploaded, memory)
    }
    /// Retains the binding in Arrow and preserves the canonical field layout when encoding SQL source arguments.
    pub fn from_arrow_with_canonical_source(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::arrow(batch, SourceArgumentLayout::Canonical, memory)
    }

    /// Reuses the admitted types when the resulting batch keeps the very same schema.
    pub fn from_admitted_arrow_with_canonical_source(batch: FundedBatch, admitted: ArrowArgumentTypes) -> Result<Self> {
        Self::arrow_with_types(batch, SourceArgumentLayout::Canonical, admitted)
    }

    /// Retains a single argument row built with the source row writer's canonical fields and buffers.
    pub fn from_canonical_arrow_row(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if batch.as_record_batch().num_rows() != 1 {
            return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Expected one canonical SQL argument row"));
        }
        Self::arrow(batch, SourceArgumentLayout::CanonicalRow, memory)
    }

    /// The batch must use the canonical field names and physical layouts emitted by the row encoder.
    pub fn from_row_encoded_arrow(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::arrow(batch, SourceArgumentLayout::BuiltFromRows, memory)
    }

    fn arrow(batch: FundedBatch, source_layout: SourceArgumentLayout, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let admitted = ArrowArgumentTypes::translate(batch.as_record_batch().schema(), memory, |_, _, _| Ok(()))?;
        Self::arrow_with_types(batch, source_layout, admitted)
    }

    fn arrow_with_types(batch: FundedBatch, source_layout: SourceArgumentLayout, admitted: ArrowArgumentTypes) -> Result<Self> {
        if !Arc::ptr_eq(batch.as_record_batch().schema_ref(), &admitted.schema) {
            return Err(Anomaly::from_code(crate::errors::ARGUMENT_SCHEMA, "Arrow argument batch does not use the admitted schema"));
        }
        let ArrowArgumentTypes { types, reservation: schema_reservation, .. } = admitted;
        let memory = Arc::clone(schema_reservation.budget());
        let types = Arc::new(types);
        let row_count = batch.as_record_batch().num_rows();
        let chunk = Arc::new(ArgumentChunk::Arrow { batch, types: Arc::clone(&types), source_layout, _reservation: Arc::clone(&schema_reservation) });
        Ok(Self { types, chunks: Arc::new(vec![(0, chunk)]), memory, schema_reservation, row_count })
    }
    pub fn from_rows(rows: Vec<Vec<Value>>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = rows.first().map_or(0, Vec::len);
        let mut types = vec![LogicalType::Nothing; width];
        for row in &rows {
            if row.len() != width { return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Argument rows have different widths")); }
            for (ty, value) in types.iter_mut().zip(row) { *ty = ty.join(&value.logical_type()); }
        }
        Self::new(types, rows, memory)
    }
    pub fn from_packed_rows(rows: Vec<Vec<Value>>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut arguments = Self::from_rows(rows, memory)?;
        // These columns use the row encoder's exact source layout, including the null representation.
        let batch = arguments.source_columnar_batch(memory)?;
        arguments.chunks = Arc::new(vec![(0, Arc::new(ArgumentChunk::Arrow {
            batch, types: Arc::clone(&arguments.types), source_layout: SourceArgumentLayout::BuiltFromRows,
            _reservation: Arc::clone(&arguments.schema_reservation),
        }))]);
        Ok(arguments)
    }

    pub fn built_from_rows(&self) -> bool {
        self.chunks.iter().any(|(_, chunk)| matches!(chunk.as_ref(), ArgumentChunk::Arrow {
            source_layout: SourceArgumentLayout::BuiltFromRows, ..
        }))
    }

    pub fn types(&self) -> &[LogicalType] { &self.types }
    /// Opened-vector field types for query or DML binding; source payload fields remain available through `types`.
    pub fn execution_types(&self) -> impl Iterator<Item = LogicalType> + '_ { self.types.iter().map(rtdb_columnar::execution_type) }
    pub fn row_count(&self) -> usize { self.row_count }
    pub fn single_arrow_page(&self) -> Option<&FundedBatch> {
        match self.chunks.as_slice() {
            [(_, chunk)] => match chunk.as_ref() {
                ArgumentChunk::Arrow { batch, .. } => Some(batch),
                ArgumentChunk::Rows { .. } => None,
            },
            _ => None,
        }
    }
    /// Returns the Arrow page holding the first argument row, if that row was bound as Arrow.
    pub fn first_arrow_page(&self) -> Option<&FundedBatch> {
        match self.chunks.iter().map(|(_, chunk)| chunk.as_ref()).find(|chunk| chunk.len() != 0)? {
            ArgumentChunk::Arrow { batch, .. } => Some(batch),
            ArgumentChunk::Rows { .. } => None,
        }
    }

    /// Builds one document operation from a stream bound as uniformly typed Arrow pages.
    pub fn ingest_documents(&self, memory: &Arc<MemoryBudget>) -> Result<Option<ArrowDocuments>> {
        let _pages = memory.reserve(self.chunks.len().checked_mul(2 * std::mem::size_of::<&RecordBatch>()).ok_or_else(overflow)?)?;
        let Some(pages) = self.uniform_arrow_pages() else { return Ok(None); };
        ArrowDocuments::from_external_pages(&pages, memory)
    }

    pub fn ingest_named_documents(&self, names: &[String], memory: &Arc<MemoryBudget>) -> Result<Option<ArrowDocuments>> {
        if let Some(documents) = self.ingest_documents(memory)? { return Ok(Some(documents)); }
        if !self.chunks.iter().any(|(_, chunk)| matches!(chunk.as_ref(), ArgumentChunk::Arrow { .. })) { return Ok(None); }
        let batch = self.source_columnar_batch(memory)?;
        let batch = batch.as_record_batch();
        if names.len() != batch.num_columns() {
            return Err(Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, "Ingest column names disagree with their Arrow pages"));
        }
        let fields = batch.schema_ref().fields().iter().zip(names).map(|(field, name)| field.as_ref().clone().with_name(name)).collect::<Vec<_>>();
        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        let record = RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), batch.columns().to_vec(), &options)
            .map_err(|error| Anomaly::from_code(crate::errors::DOCUMENT_SCHEMA, error.to_string()))?;
        ArrowDocuments::from_external_pages(&[&record], memory)
    }

    pub fn rows(&self) -> impl Iterator<Item = Result<ArgumentRow<'_>>> {
        self.indexed_rows().map(|row| row.map(|(_, values)| values))
    }

    pub(crate) fn indexed_rows(&self) -> impl Iterator<Item = Result<(usize, ArgumentRow<'_>)>> {
        self.chunks.iter().flat_map(move |(start, chunk)| {
            (0..chunk.len()).map(move |index| chunk.row(index, &self.memory).map(|row| (start + index, row)))
        })
    }

    pub fn indexed_bound_rows(&self) -> impl Iterator<Item = Result<(usize, BoundArgumentRow<'_>)>> {
        self.indexed_bound_rows_with_source_types().map(|row| row.map(|(index, binding, _)| (index, binding)))
    }

    pub fn indexed_bound_rows_with_source_types(&self)
        -> impl Iterator<Item = Result<(usize, BoundArgumentRow<'_>, Option<&[LogicalType]>)>> {
        let types = self.types();
        self.chunks.iter().flat_map(move |(start, chunk)| (0..chunk.len()).map(move |row| {
            let (bound, source) = match chunk.as_ref() {
                ArgumentChunk::Rows { rows, .. } => (BoundArgumentRow::Values { values: &rows[row], types: Some(types) }, None),
                ArgumentChunk::Arrow { batch, types: physical_types, .. } => {
                    let page = batch.as_record_batch();
                    for ((field, column), ty) in page.schema_ref().fields().iter().zip(page.columns()).zip(physical_types.iter()) {
                        rtdb_columnar::validate_readable_cell(field, column.as_ref(), ty, row, &self.memory)?;
                    }
                    (BoundArgumentRow::Arrow { batch, row, types }, Some(physical_types.as_slice()))
                }
            };
            Ok((start + row, bound, source))
        }))
    }

    pub fn uniform_arrow_pages(&self) -> Option<Vec<&RecordBatch>> {
        let pages = self.chunks.iter().map(|(_, chunk)| match chunk.as_ref() {
            ArgumentChunk::Arrow { batch, .. } => Some(batch.as_record_batch()),
            ArgumentChunk::Rows { .. } => None,
        }).collect::<Option<Vec<_>>>()?;
        let first = pages.first()?.schema_ref();
        pages.iter().all(|page| page.schema_ref() == first).then_some(pages)
    }

    /// Appends argument rows in order and widens each positional column's type.
    pub fn append(&mut self, other: Self) -> Result<()> {
        self.append_rows(other, self.row_count)
    }
    fn append_rows(&mut self, other: Self, start: usize) -> Result<()> {
        if self.types.len() != other.types.len() { return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Coalesced SQL arguments have different widths")); }
        let count = self.row_count.checked_add(other.row_count).ok_or_else(overflow)?;
        let types: Vec<_> = self.types.iter().zip(other.types.iter()).map(|(left, right)| if left == right { left.clone() } else { left.join(right) }).collect();
        let chunk_count = self.chunks.len().checked_add(other.chunks.len()).ok_or_else(overflow)?;
        let capacity = chunk_count.max(self.chunks.capacity());
        let width = std::mem::size_of::<(usize, Arc<ArgumentChunk>)>();
        let bytes = schema_bytes(&types)?.checked_add(capacity.checked_mul(width).ok_or_else(overflow)?).ok_or_else(overflow)?;
        let reservation = self.memory.reserve(bytes)?;
        let _scratch = self.memory.reserve(other.chunks.len().checked_mul(width).ok_or_else(overflow)?)?;
        let appended = other.chunks.iter().map(|(offset, chunk)| Ok((start.checked_add(*offset).ok_or_else(overflow)?, Arc::clone(chunk)))).collect::<Result<Vec<_>>>()?;
        // An unshared chunk list grows in place, so a statement appended to a buffer of many costs no copy of the rest.
        let chunks = Arc::make_mut(&mut self.chunks);
        if chunks.capacity() < chunk_count {
            chunks.reserve_exact(chunk_count - chunks.len());
        }
        chunks.extend(appended);
        if *self.types != types { self.types = Arc::new(types); }
        self.schema_reservation = reservation;
        self.row_count = count;
        Ok(())
    }
}

fn schema_bytes(types: &[LogicalType]) -> Result<usize> {
    types.iter().try_fold(256usize, |bytes, ty| bytes.checked_add(ty.retained_bytes()?).ok_or_else(overflow))
}





#[derive(Clone, Copy, Debug)]
pub enum ArrowDocumentWrite { Put, Insert, Patch }

#[derive(Clone, Debug)]
pub enum TxOp {
    Sql { sql: String, args: Option<SqlArguments> },
    InsertDocs { table: TableRef, documents: Documents, valid_from: Option<Timestamp>, valid_to: Option<Timestamp> },
    PutDocs { table: TableRef, documents: Documents, valid_from: Option<Timestamp>, valid_to: Option<Timestamp> },
    PutArrowDocs { table: TableRef, documents: ArrowDocuments },
    WriteArrowDocs { table: TableRef, documents: ArrowDocuments, write: ArrowDocumentWrite, valid_from: Option<Timestamp>, valid_to: Option<Timestamp> },
    PatchDocs { table: TableRef, documents: Documents, valid_from: Option<Timestamp>, valid_to: Option<Timestamp> },
    DeleteDocs { table: TableRef, ids: EntityIds, valid_from: Option<Timestamp>, valid_to: Option<Timestamp> },
    EraseDocs { table: TableRef, ids: EntityIds },
}

impl TxOp {
    pub fn sql(sql: String, parameters: Option<SqlArguments>) -> Self {
        Self::Sql { sql, args: parameters }
    }

    pub fn put_arrow(table: TableRef, documents: ArrowDocuments) -> Self {
        Self::PutArrowDocs { table, documents }
    }

    pub fn put_rows(
        table: TableRef,
        rows: Vec<StructFields<Value>>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Ok(Self::PutDocs {
            table,
            documents: Documents::new(rows, memory)?,
            valid_from: None,
            valid_to: None,
        })
    }

    pub fn retained_bytes(&self, overflow: fn() -> Anomaly) -> Result<usize> {
        Ok(match self {
            Self::Sql { sql, .. } => sql.capacity(),
            Self::InsertDocs { table, .. }
            | Self::PutDocs { table, .. }
            | Self::PutArrowDocs { table, .. }
            | Self::WriteArrowDocs { table, .. }
            | Self::PatchDocs { table, .. }
            | Self::DeleteDocs { table, .. }
            | Self::EraseDocs { table, .. } => table
                .schema
                .capacity()
                .checked_add(table.table.capacity())
                .ok_or_else(overflow)?,
        })
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packed_rows_under_memory_pressure_refuse_instead_of_keeping_rows() {
        let rows = || (0..64).map(|id| vec![Value::I64(id), Value::Utf8(format!("label {id}"))]).collect::<Vec<_>>();
        let mut refused = false;
        for limit in (1 << 10..=64 << 10).step_by(1 << 10) {
            match SqlArguments::from_packed_rows(rows(), &MemoryBudget::new(limit)) {
                Ok(arguments) => assert!(arguments.built_from_rows(), "a {limit}-byte budget kept the rows"),
                Err(error) => { assert_eq!(error.code.name, "rtdb/memory-budget-exceeded"); refused = true; }
            }
        }
        assert!(refused, "the smallest budgets refuse the arguments");
        assert!(SqlArguments::from_packed_rows(rows(), &MemoryBudget::new(1 << 24)).unwrap().built_from_rows());
    }

    #[test]
    fn coalesced_argument_batches_continue_their_error_indices() {
        let memory = MemoryBudget::new(1 << 20);
        let mut coalesced = SqlArguments::from_rows(vec![vec![Value::I64(1)]], &memory).unwrap();
        coalesced.append(SqlArguments::from_rows(vec![vec![Value::I64(2)]], &memory).unwrap()).unwrap();
        assert_eq!(coalesced.indexed_rows().map(|row| row.unwrap().0).collect::<Vec<_>>(), [0, 1]);
    }
}
