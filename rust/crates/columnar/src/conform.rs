use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType as L};

use crate::declared_places::{Placed, declared_places};
use crate::memory::sole_charge;
use crate::{FundedBatch, FundedColumn, from_field, leg_name};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

mod physical;

// Nested fields still need physical conformance even when their Arrow types compare equal.
fn unchanged_leaf(array: &dyn Array, source: &Field, target: &Field) -> bool {
    let ty = target.data_type();
    array.data_type() == ty && source.data_type() == ty && !ty.is_nested()
        && !matches!(ty, DataType::RunEndEncoded(..) | DataType::Dictionary(..))
}

fn leaf_field(source: &Field, target: &Field) -> Field {
    target.clone().with_nullable(source.is_nullable() || target.is_nullable())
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
    let schema = multiply(target.size(), 8)?;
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
    let metadata_bound = declared.metadata().iter().try_fold(multiply(declared.metadata().capacity(), std::mem::size_of::<(String, String)>())?, |bytes, (key, value)| add(bytes, add(key.capacity(), value.capacity())?))?;
    declared.fields().iter().chain(batch.schema().fields()).try_fold(add(8192, multiply(metadata_bound, 64)?)?, |bytes, field| add(bytes, multiply(field.size(), 4)?))
}

fn adapt_batch(batch: FundedBatch, declaration: DeclaredSchema, memory: &Arc<MemoryBudget>, schema_bound: usize) -> Result<DeclaredBatch> {
    let declared = declaration.schema();
    let source = Arc::clone(batch.schema());
    let (given, wanted) = (source.fields(), declared.fields());
    let positions = match declared_places(wanted.len(), given.len(), |place, column|
        wanted.get(place).zip(given.get(column)).is_some_and(|(target, field)| target.name() == field.name())) {
        Placed::All(positions) => positions,
        Placed::Undeclared(_) => return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page contains a field outside its declared schema")),
        Placed::Ambiguous(column) => {
            let name = given.get(column).map_or("", |field| field.name().as_str());
            return Err(fault(crate::errors::PAGE_COLUMN_AMBIGUOUS, &format!("More than one column of the page or of its declared schema is named {name}, and their places don't tell which is meant")));
        }
    };
    let mut schema_charge = memory.reserve(schema_bound)?;
    let page_bytes = add(512, multiply(declared.fields().len(), std::mem::size_of::<FundedColumn>())?)?;
    let mut output = memory.reserve(page_bytes)?;
    let mut fields = Vec::with_capacity(declared.fields().len());
    let mut columns: Vec<FundedColumn> = Vec::with_capacity(declared.fields().len());
    for (field, position) in declared.fields().iter().zip(positions) {
        let input = position.map(|position| -> Result<_> { Ok((source.field(position), batch.column(position)?)) }).transpose()?;
        let output = sole_charge(&mut output)?;
        if let Some((source_field, column)) = input && source_field == field.as_ref() {
            fields.push(field.as_ref().clone());
            columns.push(column.clone());
            continue;
        }
        let target = from_field(field)?;
        let source_type = input.map(|(field, _)| from_field(field)).transpose()?.unwrap_or(L::Null);
        if input.is_none() && !target.nullable() { return Err(fault(crate::errors::PAGE_MISSING_NON_NULLABLE, "Page lacks a required declared field")); }
        layout(&target, &source_type)?;
        if let Some((source_field, column)) = input
            && unchanged_leaf(column.array().as_ref(), source_field, field)
        {
            fields.push(leaf_field(source_field, field));
            columns.push(column.clone());
            continue;
        }
        let absent;
        let nulls;
        let (source_field, source_array, source_owners) = match input {
            Some((field, column)) => (field, column.array(), column.owners()),
            None => {
                absent = arrow_schema::Field::new(field.name(), arrow_schema::DataType::Null, true);
                nulls = Arc::new(arrow_array::NullArray::new(batch.num_rows())) as ArrayRef;
                (&absent, &nulls, &[][..])
            }
        };
        let (physical, array, grant) = physical::relayout_result(source_array, source_field, field, memory)?;
        let (column, residual) = FundedColumn::admit_relayout(
            array,
            grant,
            input.map(|(_, col)| col.array()),
            source_owners,
            None,
            false,
        )?;
        if let Some(mut residual) = residual {
            output.absorb(sole_charge(&mut residual)?)?;
        }
        fields.push(physical);
        columns.push(column);
    }
    let schema = Arc::new(Schema::new(fields).with_metadata(declared.metadata().clone()));
    sole_charge(&mut output)?.absorb(sole_charge(&mut schema_charge)?)?;
    let batch = FundedBatch::from_columns(schema, columns, batch.num_rows())?
        .with_schema_reservation(output);
    Ok(DeclaredBatch { batch, declared: declaration })
}

fn layout(target: &L, source: &L) -> Result<L> {
    if target == source || *source == L::Nothing { return Ok(target.clone()); }
    if *source == L::Null {
        if matches!(target, L::Union(_)) && !target.nullable() { return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "NULL has no leg in the declared union")); }
        return Ok(target.clone().maybe());
    }
    Ok(match (target, source) {
        (L::Scalar(rtdb_value::logical::ScalarType::U8), L::Scalar(rtdb_value::logical::ScalarType::I8))
        | (L::Scalar(rtdb_value::logical::ScalarType::U16), L::Scalar(rtdb_value::logical::ScalarType::I16))
        | (L::Scalar(rtdb_value::logical::ScalarType::U32), L::Scalar(rtdb_value::logical::ScalarType::I32))
        | (L::Scalar(rtdb_value::logical::ScalarType::U64), L::Scalar(rtdb_value::logical::ScalarType::I64)) => source.clone(),
        (L::Maybe(target), L::Maybe(source)) => layout(target, source)?.maybe(),
        (L::Maybe(target), source) => layout(target, source)?.maybe(),
        (target, L::Maybe(source)) if !matches!(target, L::Union(_)) => layout(target, source)?.maybe(),
        (L::Struct(target), L::Struct(source)) => {
            if source.keys().any(|name| !target.contains_key(name)) { return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page struct contains an undeclared field")); }
            L::Struct(target.iter().map(|(name, ty)| {
                let actual = source.get(name);
                if actual.is_none() && !ty.nullable() { return Err(fault(crate::errors::PAGE_MISSING_NON_NULLABLE, "Page struct lacks a required declared field")); }
                Ok((name.clone(), layout(ty, actual.unwrap_or(&L::Null))?))
            }).collect::<Result<_>>()?)
        }
        (L::List { kind, element }, L::List { kind: source_kind, element: source }) if kind == source_kind => L::List { kind: kind.clone(), element: Box::new(layout(element, source)?) },
        (L::Union(target), source) => {
            let source = source.legs();
            for actual in &source {
                let name = leg_name(actual)?;
                if !target.iter().any(|ty| leg_name(ty).is_ok_and(|target| target == name)) { return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page type has no declared union leg")); }
            }
            let mut legs = Vec::with_capacity(target.len());
            for ty in target {
                let name = leg_name(ty)?;
                let actual = source.iter().find(|actual| leg_name(actual).is_ok_and(|actual| actual == name));
                legs.push(match actual { Some(actual) => layout(ty, actual)?, None => ty.clone() });
            }
            L::from_legs(legs)
        }
        (L::RunEndEncoded { width, value }, L::RunEndEncoded { value: source, .. }) => L::RunEndEncoded { width: *width, value: Box::new(layout(value, source)?) },
        (L::RunEndEncoded { width, value }, source) => L::RunEndEncoded { width: *width, value: Box::new(layout(value, source)?) },
        (target, L::RunEndEncoded { value, .. }) => layout(target, value)?,
        _ => return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page type differs from its declared type")),
    })
}

fn fault(code: rtdb_value::error::Code, message: &str) -> Anomaly { Anomaly::from_code(code, message) }
fn add(left: usize, right: usize) -> Result<usize> { rtdb_value::byte_sum::ByteSum::of(left).plus(right).bytes_or(oversized) }
fn multiply(value: usize, factor: usize) -> Result<usize> { rtdb_value::byte_sum::ByteSum::of(value).times(factor).bytes_or(oversized) }
fn oversized() -> Anomaly { fault(crate::errors::PAGE_ALLOCATION_SIZE, "Page allocation exceeds addressable memory") }
