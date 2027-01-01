use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::{LogicalType as L, ScalarType}, ordered::{OrderedSet, StructFields}}};

use crate::declared_places::{Placed, declared_places};
use crate::memory::sole_charge;
use crate::{FundedBatch, FundedColumn, from_field, leg_name};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod conform_step;
mod physical;

use conform_step::Whole;

// Nested fields still need physical conformance even when their Arrow types compare equal.
fn unchanged_leaf(array: &dyn Array, source: &Field, target: &Field) -> bool {
    let ty = target.data_type();
    conform_step::keeps_leaf(
        array.data_type() == ty, source.data_type() == ty, ty.is_nested(),
        matches!(ty, DataType::RunEndEncoded(..) | DataType::Dictionary(..)),
    )
}

fn leaf_field(source: &Field, target: &Field) -> Field {
    target.clone().with_nullable(conform_step::may_be_null(source.is_nullable(), target.is_nullable()))
}

/// Adapts compatible physical layouts, sharing value buffers when the target can use them.
/// The caller reserves the space reported by `arrow_relayout_bound`.
/// The returned field carries the actual nullability, including nested fields.
pub fn relayout_arrow_column(array: ArrayRef, source: &arrow_schema::Field, target: &arrow_schema::Field) -> Result<(arrow_schema::Field, ArrayRef)> {
    let target_type = from_field(target)?;
    let source_type = from_field(source)?;
    layout(&target_type, &source_type)?;
    physical::relayout(array, source, target, false)
}

/// Bounds the temporary and new allocations needed to relayout an already owned array.
pub fn arrow_relayout_bound(array: &dyn arrow_array::Array, source: &arrow_schema::Field, target: &arrow_schema::Field) -> Result<usize> {
    relayout_bound(array, source, target, false)
}

/// Adapts persisted event layouts while preserving undefined cells in fields of bottom type.
pub fn relayout_event_column(array: ArrayRef, source: &arrow_schema::Field, target: &arrow_schema::Field) -> Result<(arrow_schema::Field, ArrayRef)> {
    let target_type = from_field(target)?;
    if from_field(source)?.unencoded().join(&target_type) != target_type {
        return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page type differs from its declared event type"));
    }
    physical::relayout(array, source, target, true)
}

pub fn event_relayout_bound(array: &dyn arrow_array::Array, source: &arrow_schema::Field, target: &arrow_schema::Field) -> Result<usize> {
    relayout_bound(array, source, target, true)
}

fn relayout_bound(array: &dyn Array, source: &Field, target: &Field, event: bool) -> Result<usize> {
    let schema = conform_step::field_copies(target.size()).ok_or_else(oversized)?;
    if unchanged_leaf(array, source, target) { return Ok(schema); }
    add(schema, physical::additional_bytes(&array.to_data(), source, target, event)?)
}

/// A page in a declared wire layout, retaining its schema and allocation charges.
/// The safe Rust batch marks null-bearing fields nullable; the declared wire schema preserves the caller's flags.
/// Integer buffers may retain signed execution bits under a same-width unsigned declared field.
/// Decimal precision, scale, and width must match an admitted declared leg.
pub struct DeclaredBatch { batch: FundedBatch, declared: DeclaredSchema }

impl DeclaredBatch {
    pub fn batch(&self) -> &RecordBatch { self.batch.as_record_batch() }
    pub fn funded(&self) -> &FundedBatch { &self.batch }
    pub fn declared_schema(&self) -> &SchemaRef { self.declared.schema() }
}

/// An immutable declaration whose allocation is covered by its owner's reservation.
#[derive(Clone)]
pub struct DeclaredSchema {
    schema: SchemaRef,
    _reservation: Arc<MemoryReservation>,
}

impl DeclaredSchema {
    /// The caller reserves the declaration before constructing it.
    pub fn with_reservation(schema: Schema, reservation: Arc<MemoryReservation>) -> Self {
        Self { schema: Arc::new(schema), _reservation: reservation }
    }

    pub fn schema(&self) -> &SchemaRef { &self.schema }

    pub fn conform(&self, batch: FundedBatch, memory: &Arc<MemoryBudget>) -> Result<DeclaredBatch> {
        if batch.schema() == self.schema() {
            return Ok(DeclaredBatch { batch, declared: self.clone() });
        }
        let bound = conformance_bound(&batch, self.schema())?;
        let _scratch = memory.reserve(bound)?;
        adapt_batch(batch, self.clone(), memory, bound)
    }
}

/// Conforms one page to the declared field order, preserving the reference ConformingUnloader's NULL promotion.
/// Reserves schema copies and Arrow relayout scratch before creating them.
/// Extra source fields, missing required fields, and incompatible nonnull values are errors.
/// Declared nested field order, metadata and dense union type IDs are retained.
/// Exact-schema pages retain their existing physical layout without rebuilding.
pub fn conform_batch(batch: FundedBatch, declared: &Schema, memory: &Arc<MemoryBudget>) -> Result<DeclaredBatch> {
    let bound = conformance_bound(&batch, declared)?;
    let reservation = memory.reserve(bound)?;
    let declared = DeclaredSchema::with_reservation(declared.clone(), reservation);
    if batch.schema() == declared.schema() { return Ok(DeclaredBatch { batch, declared }); }
    adapt_batch(batch, declared, memory, bound)
}

fn conformance_bound(batch: &FundedBatch, declared: &Schema) -> Result<usize> {
    let pairs = multiply(declared.metadata().len(), std::mem::size_of::<(String, String)>())?;
    let metadata = declared.metadata().iter().try_fold(pairs, |bytes, (key, value)| {
        conform_step::with_pair(bytes, key.capacity(), value.capacity()).ok_or_else(oversized)
    })?;
    let base = conform_step::schema_base(metadata).ok_or_else(oversized)?;
    declared.fields().iter().chain(batch.schema().fields()).try_fold(base, |bytes, field| {
        conform_step::with_field(bytes, field.size()).ok_or_else(oversized)
    })
}

fn adapt_batch(batch: FundedBatch, declaration: DeclaredSchema, memory: &Arc<MemoryBudget>, schema_bound: usize) -> Result<DeclaredBatch> {
    let declared = declaration.schema();
    let positions = declared_positions(batch.schema(), declared)?;
    let mut schema_charge = memory.reserve(schema_bound)?;
    let page_bytes = conform_step::page_bytes(declared.fields().len(), std::mem::size_of::<FundedColumn>()).ok_or_else(oversized)?;
    let mut output = memory.reserve(page_bytes)?;
    let mut fields = Vec::with_capacity(declared.fields().len());
    let mut columns: Vec<FundedColumn> = Vec::with_capacity(declared.fields().len());
    for (field, position) in declared.fields().iter().zip(positions) {
        let (field, column) = adapted_column(&batch, field, position, sole_charge(&mut output)?, memory)?;
        fields.push(field);
        columns.push(column);
    }
    let schema = Arc::new(Schema::new(fields).with_metadata(declared.metadata().clone()));
    sole_charge(&mut output)?.absorb(sole_charge(&mut schema_charge)?)?;
    let batch = FundedBatch::from_columns(schema, columns, batch.num_rows())?
        .with_schema_reservation(output);
    Ok(DeclaredBatch { batch, declared: declaration })
}

/// The column of the page that each declared field has, by its name.
fn declared_positions(source: &Schema, declared: &Schema) -> Result<Vec<Option<usize>>> {
    let (given, wanted) = (source.fields(), declared.fields());
    let positions = declared_places(wanted.len(), given.len(), |place, column| {
        conform_step::declared_name_matches(
            wanted.get(place).map(|field| field.name().as_str()),
            given.get(column).map(|field| field.name().as_str()),
        )
    });
    match positions {
        Placed::All(positions) => Ok(positions),
        Placed::Undeclared(_) => Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page contains a field outside its declared schema")),
        Placed::Ambiguous(column) => {
            let name = given.get(column).map_or("", |field| field.name().as_str());
            Err(fault(crate::errors::PAGE_COLUMN_AMBIGUOUS, &format!("More than one column of the page or of its declared schema is named {name}, and their places don't tell which is meant")))
        }
    }
}

/// The column of `batch` at `position` in the layout of the declared `field`, or NULLs where the page has no such column.
fn adapted_column(
    batch: &FundedBatch, field: &Field, position: Option<usize>, output: &mut MemoryReservation, memory: &Arc<MemoryBudget>,
) -> Result<(Field, FundedColumn)> {
    let input = position.map(|position| -> Result<_> { Ok((batch.schema().field(position), batch.column(position)?)) }).transpose()?;
    if let Some((source, column)) = input && source == field {
        return Ok((field.clone(), column.clone()));
    }
    require_layout(field, input.map(|(source, _)| source))?;
    adapt_storage(input, field, batch.num_rows(), output, memory)
}

fn require_layout(field: &Field, source: Option<&Field>) -> Result<()> {
    let target = from_field(field)?;
    let source_type = source.map_or(Ok(L::Null), from_field)?;
    if conform_step::lacks_required(source.is_some(), target.nullable()) {
        return Err(fault(crate::errors::PAGE_MISSING_NON_NULLABLE, "Page lacks a required declared field"));
    }
    layout(&target, &source_type).map(|_| ())
}

fn adapt_storage(
    input: Option<(&Field, &FundedColumn)>, field: &Field, rows: usize,
    output: &mut MemoryReservation, memory: &Arc<MemoryBudget>,
) -> Result<(Field, FundedColumn)> {
    match input {
        Some((source, column)) if unchanged_leaf(column.array().as_ref(), source, field) => Ok((leaf_field(source, field), column.clone())),
        Some((source, column)) => relaid_column(column.array(), source, field, Some(column), output, memory),
        None => {
            let absent = Field::new(field.name(), DataType::Null, true);
            let nulls = Arc::new(arrow_array::NullArray::new(rows)) as ArrayRef;
            relaid_column(&nulls, &absent, field, None, output, memory)
        }
    }
}

/// `array` in the layout of `field`. It shares the buffers of `held` and pays for the others. `output` takes what the estimate
/// had left.
fn relaid_column(
    array: &ArrayRef, source: &Field, field: &Field, held: Option<&FundedColumn>, output: &mut MemoryReservation, memory: &Arc<MemoryBudget>,
) -> Result<(Field, FundedColumn)> {
    let (physical, array, grant) = physical::relayout_result(array, source, field, memory)?;
    let owners = held.map_or(&[][..], |column| column.owners());
    let (column, residual) = FundedColumn::admit_relayout(array, grant, held.map(|column| column.array()), owners, None, false)?;
    if let Some(mut residual) = residual {
        output.absorb(sole_charge(&mut residual)?)?;
    }
    Ok((physical, column))
}

fn layout(target: &L, source: &L) -> Result<L> {
    if conform_step::takes_as_is(target == source, *source == L::Nothing) { return Ok(target.clone()); }
    if *source == L::Null { return null_layout(target); }
    match (target, source) {
        (L::Maybe(target), L::Maybe(source)) => Ok(layout(target, source)?.maybe()),
        (L::Maybe(target), source) => Ok(layout(target, source)?.maybe()),
        (target, source) => layout_of_value(target, source),
    }
}

fn null_layout(target: &L) -> Result<L> {
    if conform_step::refuses_null(matches!(target, L::Union(_)), target.nullable()) {
        return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "NULL has no leg in the declared union"));
    }
    Ok(target.clone().maybe())
}

/// The layout of a declared type that is no `Maybe`.
fn layout_of_value(target: &L, source: &L) -> Result<L> {
    match (target, source) {
        (L::Union(target), source) => union_layout(target, source),
        (target, L::Maybe(source)) => Ok(layout(target, source)?.maybe()),
        (target, source) => nested_layout(target, source),
    }
}

fn nested_layout(target: &L, source: &L) -> Result<L> {
    match (target, source) {
        (L::Struct(target), L::Struct(source)) => struct_layout(target, source),
        (L::List { kind, element }, L::List { kind: source_kind, element: source }) if kind == source_kind =>
            Ok(L::List { kind: kind.clone(), element: Box::new(layout(element, source)?) }),
        (target, source) => run_layout(target, source),
    }
}

fn run_layout(target: &L, source: &L) -> Result<L> {
    match (target, source) {
        (L::RunEndEncoded { width, value }, L::RunEndEncoded { value: source, .. }) =>
            Ok(L::RunEndEncoded { width: *width, value: Box::new(layout(value, source)?) }),
        (L::RunEndEncoded { width, value }, source) => Ok(L::RunEndEncoded { width: *width, value: Box::new(layout(value, source)?) }),
        (target, source) => plain_layout(target, source),
    }
}

/// The layout of a declared type without runs, over a source that can have them.
fn plain_layout(target: &L, source: &L) -> Result<L> {
    match (target, source) {
        (target, L::RunEndEncoded { value, .. }) => layout(target, value),
        (L::Scalar(target), L::Scalar(held)) if conform_step::stores_signed(whole(target), whole(held)) => Ok(source.clone()),
        _ => Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page type differs from its declared type")),
    }
}

/// A scalar as a whole number of at most 64 bits.
fn whole(scalar: &ScalarType) -> Option<Whole> {
    let bits = integer_bits(scalar)?;
    Some(Whole { signed: matches!(scalar, ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64), bits })
}

fn integer_bits(scalar: &ScalarType) -> Option<u8> {
    Some(match scalar {
        ScalarType::U8 | ScalarType::I8 => 8,
        ScalarType::U16 | ScalarType::I16 => 16,
        ScalarType::U32 | ScalarType::I32 => 32,
        ScalarType::U64 | ScalarType::I64 => 64,
        _ => return None,
    })
}

fn struct_layout(target: &StructFields<L>, source: &StructFields<L>) -> Result<L> {
    if source.keys().any(|name| !target.contains_key(name)) {
        return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page struct contains an undeclared field"));
    }
    Ok(L::Struct(target.iter().map(|(name, ty)| {
        Ok((name.clone(), member_layout(ty, source.get(name))?))
    }).collect::<Result<_>>()?))
}

fn member_layout(ty: &L, actual: Option<&L>) -> Result<L> {
    if conform_step::lacks_required(actual.is_some(), ty.nullable()) {
        return Err(fault(crate::errors::PAGE_MISSING_NON_NULLABLE, "Page struct lacks a required declared field"));
    }
    actual.map_or_else(|| layout(ty, &L::Null), |source| layout(ty, source))
}

fn union_layout(target: &OrderedSet<L>, source: &L) -> Result<L> {
    let source = source.legs();
    require_legs(target, &source)?;
    let mut legs = Vec::with_capacity(target.len());
    for ty in target {
        let name = leg_name(ty)?;
        let actual = source.iter().find(|actual| leg_name(actual).is_ok_and(|actual| actual == name));
        legs.push(match actual { Some(actual) => layout(ty, actual)?, None => ty.clone() });
    }
    Ok(L::from_legs(legs))
}

/// Refuses a source with a leg that the union does not declare.
fn require_legs(target: &OrderedSet<L>, source: &OrderedSet<L>) -> Result<()> {
    for actual in source {
        let name = leg_name(actual)?;
        if !target.iter().any(|ty| leg_name(ty).is_ok_and(|target| target == name)) { return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page type has no declared union leg")); }
    }
    Ok(())
}

fn fault(code: rtdb_value::error::Code, message: &str) -> Anomaly { Anomaly::from_code(code, message) }
fn add(left: usize, right: usize) -> Result<usize> { rtdb_storage_encoding::byte_sum::ByteSum::of(left).plus(right).bytes_or(oversized) }
fn multiply(value: usize, factor: usize) -> Result<usize> { rtdb_storage_encoding::byte_sum::ByteSum::of(value).times(factor).bytes_or(oversized) }
fn oversized() -> Anomaly { fault(crate::errors::PAGE_ALLOCATION_SIZE, "Page allocation exceeds addressable memory") }
