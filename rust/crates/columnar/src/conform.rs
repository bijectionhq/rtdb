use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch, cast::AsArray, make_array};
use arrow_buffer::Buffer;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef, UnionMode};
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType as L};

use crate::{FundedBatch, FundedColumn, from_field, leg_name};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

mod physical;

/// Checks for dense union IDs that differ from their field positions.
/// Descends into dense unions, structs, lists, fixed-size lists, maps and run-end values.
pub fn has_non_ordinal_dense_union(data_type: &DataType) -> bool {
    match data_type {
        DataType::Union(fields, UnionMode::Dense) => fields.iter().enumerate().any(|(index, (id, field))| {
            id as usize != index || has_non_ordinal_dense_union(field.data_type())
        }),
        DataType::Struct(fields) => fields.iter().any(|field| has_non_ordinal_dense_union(field.data_type())),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _)
        | DataType::RunEndEncoded(_, field) => has_non_ordinal_dense_union(field.data_type()),
        _ => false,
    }
}

/// Rewrites dense union IDs to their field positions, retaining child values and offsets.
/// The caller reserves scratch for the new tags and layout metadata.
/// Returns `None` when no dense union needs new IDs.
pub fn normalize_dense_union_ids(column: &ArrayRef) -> Result<Option<ArrayRef>> {
    if !has_non_ordinal_dense_union(column.data_type()) {
        return Ok(None);
    }
    rewrite_dense_union_ids(column).map(Some)
}

fn rewrite_dense_union_ids(column: &ArrayRef) -> Result<ArrayRef> {
    let data = column.to_data();
    let mut children = data.child_data().to_vec();
    let mut buffers = data.buffers().to_vec();
    let mut rewrite_child = |index: usize, field: &FieldRef| -> Result<FieldRef> {
        if !has_non_ordinal_dense_union(field.data_type()) {
            return Ok(Arc::clone(field));
        }
        let child = rewrite_dense_union_ids(&make_array(children[index].clone()))?;
        children[index] = child.to_data();
        Ok(Arc::new(field.as_ref().clone().with_data_type(child.data_type().clone())))
    };
    let data_type = match data.data_type() {
        DataType::List(field) => DataType::List(rewrite_child(0, field)?),
        DataType::FixedSizeList(field, size) => DataType::FixedSizeList(rewrite_child(0, field)?, *size),
        DataType::Map(field, sorted) => DataType::Map(rewrite_child(0, field)?, *sorted),
        DataType::RunEndEncoded(ends, values) => DataType::RunEndEncoded(Arc::clone(ends), rewrite_child(1, values)?),
        DataType::Struct(fields) => DataType::Struct(fields.iter().enumerate()
            .map(|(index, field)| rewrite_child(index, field)).collect::<Result<_>>()?),
        DataType::Union(fields, UnionMode::Dense) => {
            let mut ordinals = [None; 128];
            let mut remap = false;
            let mut legs = Vec::with_capacity(fields.len());
            for (index, (id, field)) in fields.iter().enumerate() {
                let ordinal = i8::try_from(index).map_err(|_| invalid_union_layout("Dense union exceeds the type ID range"))?;
                ordinals[id as usize] = Some(ordinal);
                remap |= id != ordinal;
                legs.push((ordinal, rewrite_child(index, field)?));
            }
            if remap {
                let tags = column.as_union().type_ids().iter().map(|&id| {
                    ordinals.get(id as usize).copied().flatten().ok_or_else(|| invalid_union_layout("Union type ID has no field"))
                }).collect::<Result<Vec<_>>>()?;
                buffers[0] = Buffer::from_vec(tags);
            }
            DataType::Union(legs.into_iter().collect(), UnionMode::Dense)
        }
        _ => unreachable!("only layouts with non-ordinal dense unions are rewritten"),
    };
    let data = data.into_builder().data_type(data_type).buffers(buffers).child_data(children)
        .build().map_err(|error| invalid_union_layout(error.to_string()))?;
    Ok(make_array(data))
}

fn invalid_union_layout(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_UNION_LAYOUT, message)
}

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
    if source.fields().iter().any(|field| !declared.fields().iter().any(|target| target.name() == field.name())) {
        return Err(fault(crate::errors::PAGE_OUTSIDE_DECLARED_TYPE, "Page contains a field outside its declared schema"));
    }
    let positions = declared.fields().iter().enumerate().map(|(index, field)| {
        if source.fields().get(index).is_some_and(|candidate| candidate.name() == field.name()) { Some(index) }
        else { source.fields().iter().rposition(|candidate| candidate.name() == field.name()) }
    }).collect::<Vec<_>>();
    let mut schema_charge = memory.reserve(schema_bound)?;
    let page_bytes = add(512, multiply(declared.fields().len(), std::mem::size_of::<FundedColumn>())?)?;
    let mut output = memory.reserve(page_bytes)?;
    let mut fields = Vec::with_capacity(declared.fields().len());
    let mut columns: Vec<FundedColumn> = Vec::with_capacity(declared.fields().len());
    for (field, position) in declared.fields().iter().zip(positions) {
        let input = position.map(|position| (source.field(position), &batch.columns()[position]));
        let output = Arc::get_mut(&mut output).expect("Conformance owns the output reservation");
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
            output.absorb(Arc::get_mut(&mut residual).expect("conformance residual has a single owner"))?;
        }
        fields.push(physical);
        columns.push(column);
    }
    let schema = Arc::new(Schema::new(fields).with_metadata(declared.metadata().clone()));
    Arc::get_mut(&mut output)
        .expect("Conformance owns the output reservation")
        .absorb(Arc::get_mut(&mut schema_charge).expect("Conformance owns the schema reservation"))?;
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
fn add(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(|| fault(crate::errors::PAGE_ALLOCATION_SIZE, "Page allocation exceeds addressable memory")) }
fn multiply(value: usize, factor: usize) -> Result<usize> { value.checked_mul(factor).ok_or_else(|| fault(crate::errors::PAGE_ALLOCATION_SIZE, "Page allocation exceeds addressable memory")) }
