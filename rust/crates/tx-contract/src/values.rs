use rtdb_storage_encoding::ordered::StructFields;
pub use crate::write_intent::write_intent_step::ArrowDocumentWrite;
use std::{borrow::Cow, ops::Deref, sync::Arc};

use arrow_array::{Array, ArrayRef, StructArray};
#[cfg(test)]
use arrow_array::{ListArray, RecordBatch, cast::AsArray};
use arrow_schema::{DataType, Field, Fields, SchemaRef};
#[cfg(test)]
use arrow_schema::Schema;
use rtdb_budget::allocation::allocation_overflow as overflow;
use rtdb_columnar::{FundedBatch, from_field};
use rtdb_columnar::documents::{ArrowDocuments, Documents, plain_scalar_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::LogicalType, value::Value}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod values_step;

#[test]
fn temporal_ingest_preserves_arrow_layout_and_document_values() {
    use rtdb_storage_encoding::logical::TimeUnit;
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
    let documents = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap();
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
    let docs = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap();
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
    let null_first = ArrowDocuments::from_ingest_batch(&null_first, &memory).unwrap();
    assert_eq!(null_first.array().column_by_name("number").unwrap().data_type(), &DataType::Null);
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
    let output = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap();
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
    let docs = ArrowDocuments::from_ingest_batch(&batch, &memory).unwrap();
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
        let bytes = ids.iter().try_fold(values_step::slots(ids.capacity(), std::mem::size_of::<EntityId>()).ok_or_else(overflow)?, |bytes, id| {
            if matches!(id, EntityId::Binary(_)) {
                return Err(Anomaly::invalid_entity_id("An ID must be a string, keyword, signed integer, or UUID"));
            }
            values_step::grown(bytes, id.retained_bytes()).ok_or_else(overflow)
        })?;
        Ok(Self { ids: Arc::new(ids), _reservation: memory.reserve(values_step::grown(bytes, 128).ok_or_else(overflow)?)? })
    }
    pub fn ids(&self) -> &[EntityId] { &self.ids }
}

#[derive(Clone, Debug)]
enum ArgumentChunk {
    Rows { rows: Vec<Vec<Value>>, types: Arc<Vec<LogicalType>>, _reservation: Arc<MemoryReservation> },
    Arrow { batch: FundedBatch, types: Arc<Vec<LogicalType>>, _reservation: Arc<MemoryReservation> },
}

impl ArgumentChunk {
    fn len(&self) -> usize {
        match self {
            Self::Rows { rows, .. } => rows.len(),
            Self::Arrow { batch, .. } => batch.as_record_batch().num_rows(),
        }
    }

    fn row(&self, index: usize, memory: &Arc<MemoryBudget>) -> Result<ArgumentRow<'_>> {
        match self {
            Self::Rows { rows, .. } => Ok(ArgumentRow::borrowed(rows.get(index).ok_or_else(crate::errors::overflow)?)),
            Self::Arrow { batch, types, .. } => {
                let batch = batch.as_record_batch();
                let schema = batch.schema_ref();
                let columns = || schema.fields().iter().zip(batch.columns());
                let base = values_step::slots(types.len(), std::mem::size_of::<Value>()).ok_or_else(overflow)?;
                let bound = columns().try_fold(base, |bytes, (field, column)| {
                    values_step::grown(bytes, rtdb_columnar::estimate_read_value_bytes(field, column.as_ref(), index)?)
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

    /// The row at `index` under the types `shared` by all arguments, or else under those of this chunk.
    fn bound_row<'a>(&'a self, index: usize, shared: Option<&'a [LogicalType]>, memory: &Arc<MemoryBudget>) -> Result<BoundArgumentRow<'a>> {
        match self {
            Self::Rows { rows, types, .. } => Ok(BoundArgumentRow::Values {
                values: rows.get(index).ok_or_else(crate::errors::overflow)?, types: Some(shared.unwrap_or(types.as_slice())),
            }),
            Self::Arrow { batch, types, .. } => {
                let page = batch.as_record_batch();
                for ((field, column), ty) in page.schema_ref().fields().iter().zip(page.columns()).zip(types.iter()) {
                    rtdb_columnar::validate_readable_cell(field, column.as_ref(), ty, index, memory)?;
                }
                Ok(BoundArgumentRow::Arrow { batch, row: index, types: shared.unwrap_or(types.as_slice()) })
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
        if !values_step::same_width(schema.fields().len(), columns.len()) { return Err(invalid_layout()); }
        Self::translate(schema, memory, |index, field, logical| {
            let column = columns.get(index).ok_or_else(invalid_layout)?.as_ref();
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
        if !rows.iter().all(|row| values_step::same_width(row.len(), types.len())) { return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Argument rows have different widths")); }
        for row in &mut rows { row.iter_mut().try_for_each(Value::admit_object_dates)?; }
        let bytes = rows_bytes(&rows)?;
        let schema_reservation = memory.reserve(schema_bytes(&types)?)?;
        let row_count = rows.len();
        let types = Arc::new(types);
        let chunk = Arc::new(ArgumentChunk::Rows { rows, types: Arc::clone(&types), _reservation: memory.reserve(values_step::grown(bytes, 256).ok_or_else(overflow)?)? });
        Ok(Self { types, chunks: Arc::new(vec![(0, chunk)]), memory: Arc::clone(memory), schema_reservation, row_count })
    }
    pub fn from_arrow(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let admitted = ArrowArgumentTypes::translate(batch.as_record_batch().schema(), memory, |_, _, _| Ok(()))?;
        Self::from_admitted_arrow(batch, admitted)
    }


    /// Reuses the admitted types when the resulting batch keeps the very same schema.
    pub fn from_admitted_arrow(batch: FundedBatch, admitted: ArrowArgumentTypes) -> Result<Self> {
        if !Arc::ptr_eq(batch.as_record_batch().schema_ref(), &admitted.schema) {
            return Err(Anomaly::from_code(crate::errors::ARGUMENT_SCHEMA, "Arrow argument batch does not use the admitted schema"));
        }
        let ArrowArgumentTypes { types, reservation: schema_reservation, .. } = admitted;
        let memory = Arc::clone(schema_reservation.budget());
        let types = Arc::new(types);
        let row_count = batch.as_record_batch().num_rows();
        let chunk = Arc::new(ArgumentChunk::Arrow { batch, types: Arc::clone(&types), _reservation: Arc::clone(&schema_reservation) });
        Ok(Self { types, chunks: Arc::new(vec![(0, chunk)]), memory, schema_reservation, row_count })
    }

    /// Retains a single argument row built with the source row writer's canonical fields and buffers.
    pub fn from_canonical_arrow_row(batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        if !values_step::one_row(batch.as_record_batch().num_rows()) {
            return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Expected one canonical SQL argument row"));
        }
        Self::from_arrow(batch, memory)
    }
    pub fn from_rows(rows: Vec<Vec<Value>>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let width = rows.first().map_or(0, Vec::len);
        let mut types = vec![LogicalType::Nothing; width];
        for row in &rows {
            if !values_step::same_width(row.len(), width) { return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Argument rows have different widths")); }
            for (ty, value) in types.iter_mut().zip(row) { *ty = ty.join(&value.logical_type()); }
        }
        Self::new(types, rows, memory)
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

    pub fn rows(&self) -> impl Iterator<Item = Result<ArgumentRow<'_>>> {
        self.indexed_rows().map(|row| row.map(|(_, values)| values))
    }

    pub(crate) fn indexed_rows(&self) -> impl Iterator<Item = Result<(usize, ArgumentRow<'_>)>> {
        self.chunks.iter().flat_map(move |(start, chunk)| {
            (0..chunk.len()).map(move |index| chunk.row(index, &self.memory).map(|row| (start + index, row)))
        })
    }

    /// Each row with the types that its statement is planned under: those of the arguments it was submitted with. The
    /// types of all arguments together can hold the types and fields of other executions, and a type decides which
    /// overload runs and whether a literal beside a parameter is cast.
    pub fn indexed_bound_rows(&self) -> impl Iterator<Item = Result<(usize, BoundArgumentRow<'_>)>> {
        // Where the arguments differ in nullability alone, one plan answers for all of them.
        let shared = self.types.iter().all(one_scalar).then_some(self.types());
        self.chunks.iter().flat_map(move |(start, chunk)| (0..chunk.len()).map(move |row| {
            Ok((start + row, chunk.bound_row(row, shared, &self.memory)?))
        }))
    }

    /// Appends argument rows in order and widens each positional column's type.
    pub fn append(&mut self, other: Self) -> Result<()> {
        self.append_rows(other, self.row_count)
    }
    fn append_rows(&mut self, other: Self, start: usize) -> Result<()> {
        if !values_step::same_width(self.types.len(), other.types.len()) { return Err(Anomaly::from_code(crate::errors::INCORRECT_SQL_ARG_COUNT, "Coalesced SQL arguments have different widths")); }
        let count = values_step::grown(self.row_count, other.row_count).ok_or_else(overflow)?;
        let types: Vec<_> = self.types.iter().zip(other.types.iter()).map(|(left, right)| if left == right { left.clone() } else { left.join(right) }).collect();
        let chunk_count = values_step::grown(self.chunks.len(), other.chunks.len()).ok_or_else(overflow)?;
        let capacity = values_step::capacity_after(chunk_count, self.chunks.capacity());
        let width = std::mem::size_of::<(usize, Arc<ArgumentChunk>)>();
        let bytes = values_step::slots_beyond(schema_bytes(&types)?, capacity, width).ok_or_else(overflow)?;
        let reservation = self.memory.reserve(bytes)?;
        let _scratch = self.memory.reserve(values_step::slots(other.chunks.len(), width).ok_or_else(overflow)?)?;
        let appended = other.chunks.iter().map(|(offset, chunk)| Ok((values_step::grown(start, *offset).ok_or_else(overflow)?, Arc::clone(chunk)))).collect::<Result<Vec<_>>>()?;
        // An unshared chunk list grows in place, so a statement appended to a buffer of many costs no copy of the rest.
        let chunks = Arc::make_mut(&mut self.chunks);
        if let Some(more) = values_step::shortfall(chunks.capacity(), chunks.len(), chunk_count) {
            chunks.reserve_exact(more);
        }
        chunks.extend(appended);
        if *self.types != types { self.types = Arc::new(types); }
        self.schema_reservation = reservation;
        self.row_count = count;
        Ok(())
    }
}

/// Whether every value of `ty` is null or of one scalar type.
fn one_scalar(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_) => true,
        LogicalType::Maybe(value) => matches!(value.as_ref(), LogicalType::Scalar(_)),
        _ => false,
    }
}

fn schema_bytes(types: &[LogicalType]) -> Result<usize> {
    types.iter().try_fold(256usize, |bytes, ty| values_step::grown(bytes, ty.retained_bytes()?).ok_or_else(overflow))
}

/// What the rows take with the slots of their values and what each value holds beside its slot.
fn rows_bytes(rows: &Vec<Vec<Value>>) -> Result<usize> {
    let mut bytes = values_step::slots(rows.capacity(), std::mem::size_of::<Vec<Value>>()).ok_or_else(overflow)?;
    for row in rows {
        bytes = values_step::slots_beyond(bytes, row.capacity(), std::mem::size_of::<Value>()).ok_or_else(overflow)?;
        for value in row { bytes = values_step::grown(bytes, value.retained_bytes()?).ok_or_else(overflow)?; }
    }
    Ok(bytes)
}

/// What decides the meaning of a SQL statement beside its text and its arguments, which carry their own types. The session
/// makes it once, when it takes the statement, and the transaction binds the statement by it alone. It has no default, so a
/// new part of it cannot be forgotten.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlBinding {
    /// The schemas in which a name without one is looked up.
    pub search_path: Vec<String>,
    /// The zone of the session when the statement began.
    pub timezone: String,
    /// The tables that the names of the statement reached when it was prepared, and those before them on the search path
    /// that were not there. Empty where nothing prepared it.
    pub tables: Vec<(TableRef, bool)>,
}

impl SqlBinding {
    /// The binding of a statement that no session sent.
    #[cfg(any(test, feature = "test-support"))]
    pub fn in_public() -> Self { Self { search_path: vec!["public".into()], timezone: "UTC".into(), tables: Vec::new() } }

    fn retained_bytes(&self) -> Option<usize> {
        let text = |bytes: usize, text: &String| values_step::text_bytes(bytes, text.capacity());
        let bytes = self.search_path.iter().try_fold(text(256, &self.timezone)?, text)?;
        self.tables.iter().try_fold(bytes, |bytes, (table, _)| values_step::table_bytes(bytes, table.schema.capacity(), table.table.capacity()))
    }
}

#[derive(Clone, Debug)]
pub enum TxOp {
    /// `binding` is absent until a session has taken the statement ([`TxOp::bind_sql`]). No transaction runs one without it.
    Sql { sql: String, args: Option<SqlArguments>, binding: Option<Arc<SqlBinding>> },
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
        Self::Sql { sql, args: parameters, binding: None }
    }

    /// A statement that its session prepared.
    pub fn bound_sql(sql: String, parameters: Option<SqlArguments>, binding: Arc<SqlBinding>) -> Self {
        Self::Sql { sql, args: parameters, binding: Some(binding) }
    }

    /// Gives a SQL statement that has no binding yet the one of the session that takes it.
    pub fn bind_sql(&mut self, session: &Arc<SqlBinding>) {
        if let Self::Sql { binding, .. } = self { binding.get_or_insert_with(|| Arc::clone(session)); }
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
            Self::Sql { sql, binding, .. } => binding.as_ref().map_or(Some(0), |binding| binding.retained_bytes())
                .and_then(|bytes| values_step::grown(bytes, sql.capacity())).ok_or_else(overflow)?,
            Self::InsertDocs { table, .. }
            | Self::PutDocs { table, .. }
            | Self::PutArrowDocs { table, .. }
            | Self::WriteArrowDocs { table, .. }
            | Self::PatchDocs { table, .. }
            | Self::DeleteDocs { table, .. }
            | Self::EraseDocs { table, .. } => values_step::grown(table.schema.capacity(), table.table.capacity())
                .ok_or_else(overflow)?,
        })
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coalesced_argument_batches_continue_their_error_indices() {
        let memory = MemoryBudget::new(1 << 20);
        let mut coalesced = SqlArguments::from_rows(vec![vec![Value::I64(1)]], &memory).unwrap();
        coalesced.append(SqlArguments::from_rows(vec![vec![Value::I64(2)]], &memory).unwrap()).unwrap();
        assert_eq!(coalesced.indexed_rows().map(|row| row.unwrap().0).collect::<Vec<_>>(), [0, 1]);
    }

    #[test]
    fn a_coalesced_row_keeps_the_types_it_was_submitted_with() {
        let memory = MemoryBudget::new(1 << 20);
        let args = |value| SqlArguments::from_rows(vec![vec![value]], &memory).unwrap();
        let types = |arguments: &SqlArguments| arguments.indexed_bound_rows().map(|row| match row.unwrap().1 {
            BoundArgumentRow::Values { types: Some(types), .. } => types.to_vec(),
            _ => panic!("value rows carry types"),
        }).collect::<Vec<_>>();
        let mut nullable = args(Value::I64(1));
        nullable.append(args(Value::Null)).unwrap();
        assert_eq!(types(&nullable), [nullable.types().to_vec(), nullable.types().to_vec()]);

        let (number, text) = (Value::I64(1), Value::Utf8("one".into()));
        let mut mixed = args(number.clone());
        mixed.append(args(text.clone())).unwrap();
        assert_eq!(types(&mixed), [vec![number.logical_type()], vec![text.logical_type()]]);
    }
}
