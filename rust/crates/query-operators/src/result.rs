use std::sync::Arc;

use arrow_array::{ArrayRef, NullArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef};
use rtdb_columnar::{FundedBatch, FundedColumn, to_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::Schema;
use rtdb_value::{error::Result, list_value::ListValue, logical::{ListKind, LogicalType, ScalarType}, numeric::{floating_value, integer, integer_cell}, value::Value};

use rtdb_columnar::{Column, ColumnBatch};
use crate::invalid;

pub struct ResultArrowSchema {
    schema: SchemaRef,
    reservation: Arc<MemoryReservation>,
}

impl ResultArrowSchema {
    pub fn schema(&self) -> &SchemaRef { &self.schema }
    pub fn reservation(&self) -> &Arc<MemoryReservation> { &self.reservation }

    pub fn into_parts(self) -> (SchemaRef, Arc<MemoryReservation>) {
        (self.schema, self.reservation)
    }

    pub fn funded_batch(&self, columns: Vec<FundedColumn>, count: usize) -> Result<FundedBatch> {
        Ok(FundedBatch::from_columns(Arc::clone(&self.schema), columns, count)?
            .with_schema_reservation(Arc::clone(&self.reservation)))
    }

    pub fn funded_batch_with_page_reservation(
        &self,
        columns: Vec<FundedColumn>,
        count: usize,
        page_reservation: Arc<MemoryReservation>,
        memory: &Arc<MemoryBudget>,
    ) -> Result<FundedBatch> {
        let retained = if page_reservation.bytes() == 0 && page_reservation.backing().is_empty() {
            Arc::clone(&self.reservation)
        } else {
            memory.reserve_with_backing(0, [page_reservation, Arc::clone(&self.reservation)].into_iter())?
        };
        Ok(FundedBatch::from_columns(Arc::clone(&self.schema), columns, count)?
            .with_schema_reservation(retained))
    }

    pub fn new(
        logical: &Schema, indices: impl Iterator<Item = usize> + Clone, defer: &impl Fn(usize) -> bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let overflow = || invalid(crate::errors::BATCH_SIZE, "Output schema allocation bound overflow");
        let bound = indices.clone().try_fold(256usize, |bytes, index| {
            let field = crate::field_at(logical, index)?;
            let ty = if defer(index) { 0 } else { field.data_type.retained_bytes()? };
            ty.checked_add(field.name.len()).and_then(|size| size.checked_mul(8))
                .and_then(|size| size.checked_add(1024))
                .and_then(|size| size.checked_add(bytes)).ok_or_else(overflow)
        })?;
        let mut reservation = memory.reserve(bound)?;
        let fields = indices.map(|index| {
            let field = crate::field_at(logical, index)?;
            if defer(index) { Ok(ArrowField::new(&field.name, DataType::Null, true)) }
            else { to_field(&field.name, &field.data_type) }
        }).collect::<Result<Vec<_>>>()?;
        let schema = Arc::new(ArrowSchema::new(fields));
        let bytes = schema.fields().iter().try_fold(256usize, |bytes, field| {
            field.size().checked_add(32).and_then(|size| size.checked_add(bytes)).ok_or_else(overflow)
        })?;
        crate::sole(&mut reservation)?.settle_to(bytes)?;
        Ok(Self { schema, reservation })
    }

    pub fn cached<'a>(
        cache: &'a mut Option<Self>, logical: &Schema, memory: &Arc<MemoryBudget>,
    ) -> Result<&'a Self> {
        Ok(match cache {
            Some(schema) => &*schema,
            empty => &*empty.insert(Self::new(logical, 0..logical.len(), &|_| false, memory)?),
        })
    }
}

pub fn check_output_width(schema: &Schema, batch: &ColumnBatch) -> Result<()> {
    if batch.columns.len() != schema.len() { return Err(invalid(crate::errors::ROW_WIDTH, "Operator output differs from its declared schema")); }
    Ok(())
}

pub fn column_batch(schema: &Schema, memory: &Arc<MemoryBudget>, batch: ColumnBatch) -> Result<FundedBatch> {
    check_output_width(schema, &batch)?;
    let arrow = ResultArrowSchema::new(schema, 0..schema.len(), &|_| false, memory)?;
    cached_column_batch(schema, &arrow, memory, batch)
}

pub fn cached_column_batch(
    schema: &Schema, arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, batch: ColumnBatch,
) -> Result<FundedBatch> {
    emit_columns(schema, arrow, memory, &batch, &|_| false)
}

enum EmittedFunding<'a> {
    Copy,
    Shared(&'a Arc<MemoryReservation>),
    Relayout(&'a ArrayRef, &'a Arc<MemoryReservation>),
}

fn emit_columns(
    schema: &Schema, arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, batch: &ColumnBatch,
    defer: &impl Fn(usize) -> bool,
) -> Result<FundedBatch> {
    let mut indices = 0..schema.len();
    emit_result_page(arrow, memory, batch.len, |field, page| {
        let index = indices.next().ok_or_else(|| crate::broken("An output field has no input column"))?;
        let (array, scratch, funding) = if defer(index) {
            let scratch = memory.reserve(256)?;
            (Arc::new(NullArray::new(batch.len)) as ArrayRef, scratch, EmittedFunding::Copy)
        } else {
            emit_result_column(batch, index, &crate::field_at(schema, index)?.data_type, field, false, memory)?
        };
        let (source_array, source_reservation, share_all) = match funding {
            EmittedFunding::Copy => (None, None, false),
            EmittedFunding::Shared(charge) => (None, Some(charge), true),
            EmittedFunding::Relayout(source, charge) => (Some(source), Some(charge), false),
        };
        let (column, residual) = FundedColumn::admit_relayout(
            array,
            scratch,
            source_array,
            &[],
            source_reservation,
            share_all,
        )?;
        if let Some(mut residual) = residual {
            page.absorb(crate::sole(&mut residual)?)?;
        }
        Ok(column)
    })
}

fn emit_result_page(
    arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, rows: usize,
    mut emit: impl FnMut(&ArrowField, &mut MemoryReservation) -> Result<FundedColumn>,
) -> Result<FundedBatch> {
    let overflow = || invalid(crate::errors::BATCH_SIZE, "Output batch allocation bound overflow");
    let fields = arrow.schema.fields();
    let bytes = fields.len().checked_mul(std::mem::size_of::<FundedColumn>())
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<FundedBatch>() + 256)).ok_or_else(overflow)?;
    let mut reservation = memory.reserve(bytes)?;
    let page = crate::sole(&mut reservation)?;
    let columns = fields.iter().map(|field| emit(field, page)).collect::<Result<Vec<_>>>()?;
    arrow.funded_batch_with_page_reservation(columns, rows, reservation, memory)
}

fn emit_result_column<'a>(
    batch: &'a ColumnBatch, source: usize, logical: &LogicalType, layout: &ArrowField,
    selected_probe: bool, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>, EmittedFunding<'a>)> {
    let column = crate::column_at(batch, source)?;
    if let Column::Arrow { logical: Some(_), .. } = column {
        let bound = layout.size().checked_mul(4).and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(|| invalid(crate::errors::BATCH_SIZE, "Output batch allocation bound overflow"))?;
        let scratch = memory.reserve(bound)?;
        if let Some(array) = rtdb_columnar::conform_column(column, logical, layout) {
            return Ok((array, scratch, EmittedFunding::Shared(batch.column_reservation(source))));
        }
    }
    let relayout = if selected_probe {
        rtdb_columnar::relayout_spatial_probe_output(column, logical, layout, memory)
    } else {
        rtdb_columnar::relayout_output(column, logical, layout, memory)
    };
    if let Some((array, scratch)) = relayout? {
        let funding = match column {
            Column::Arrow { array, .. } => EmittedFunding::Relayout(array, batch.column_reservation(source)),
            _ => EmittedFunding::Copy,
        };
        return Ok((array, scratch, funding));
    }
    if let Some((array, scratch)) = column.relayout_floats(batch.len, layout, memory)? {
        return Ok((array, scratch, EmittedFunding::Copy));
    }
    // The full writer still determines error order and reports original row positions.
    if let Column::Selected(selected) = column
        && let Ok(Some((array, scratch))) = selected.copy_mixed_result(column, logical, layout, memory)
    {
        return Ok((array, scratch, EmittedFunding::Copy));
    }
    let short = has_short_integer(logical);
    let mut members = memory.reserve(0)?;
    let (array, scratch) = rtdb_columnar::copy_evaluated_cells(logical, batch.len, memory,
        |row| column.bound(row), |row| {
            let value = column.value(row)?;
            if short { return with_declared_integers(value, logical, crate::sole(&mut members)?); }
            // An INTEGER that arithmetic widened past its type gives a DOUBLE beside a REAL.
            match (logical, value) {
                (LogicalType::Scalar(ScalarType::F32), Value::F64(number)) => Ok(floating_value(number, &ScalarType::F32)),
                (LogicalType::Maybe(inner), Value::F64(number)) if **inner == LogicalType::Scalar(ScalarType::F32) =>
                    Ok(floating_value(number, &ScalarType::F32)),
                (_, value) => Ok(value),
            }
        })?;
    Ok((array, scratch, EmittedFunding::Copy))
}

/// Whether a value of `ty` can hold an integer of a type shorter than BIGINT, itself or within.
fn has_short_integer(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(scalar) => matches!(scalar, ScalarType::I8 | ScalarType::I16 | ScalarType::I32),
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } | LogicalType::List { element: inner, .. } =>
            has_short_integer(inner),
        LogicalType::Struct(fields) => fields.values().any(has_short_integer),
        LogicalType::Union(legs) => legs.iter().any(has_short_integer),
        LogicalType::Nothing | LogicalType::Null => false,
    }
}

/// `value` with each integer in the type that `declared` gives it, in a list, a map or a record too. Arithmetic can widen a row
/// past the declared integer type, and what that type does not hold is an overflow. A value of no declared type stays as it
/// is, and the writer of the column refuses it. `members` pays for the members of a list that is written anew.
fn with_declared_integers(value: Value, declared: &LogicalType, members: &mut MemoryReservation) -> Result<Value> {
    let leg = match declared {
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => return with_declared_integers(value, inner, members),
        LogicalType::Union(legs) => match declared_leg(&value, legs.iter()) {
            Some(leg) => leg,
            None => return Ok(value),
        },
        leg => leg,
    };
    if !has_short_integer(leg) { return Ok(value); }
    let mut listed = |values: ListValue, element: &LogicalType| -> Result<ListValue> {
        if values.element_type() == *element { return Ok(values); }
        members.extend(values.len().checked_mul(std::mem::size_of::<Value>()).ok_or_else(rtdb_columnar::size_error)?)?;
        Ok(values.into_values().into_iter().map(|value| with_declared_integers(value, element, members)).collect::<Result<Vec<_>>>()?.into())
    };
    Ok(match (leg, value) {
        (LogicalType::Scalar(scalar), value) => match integer(&value) {
            Some(number) if rtdb_lang::is_signed_integer(&value.logical_type()) => integer_cell(number, scalar)?.into_value(),
            _ => value,
        },
        (LogicalType::List { kind: ListKind::List, element }, Value::List(values)) => Value::List(listed(values, element)?),
        (LogicalType::List { kind: ListKind::FixedSizeList(_), element }, Value::FixedSizeList(values)) => Value::FixedSizeList(listed(values, element)?),
        (LogicalType::List { kind: ListKind::Set, element }, Value::Set(values)) =>
            Value::Set(values.into_iter().map(|value| with_declared_integers(value, element, members)).collect::<Result<_>>()?),
        (LogicalType::List { kind: ListKind::Map { .. }, element }, Value::Map { entries, sorted }) => {
            let LogicalType::Struct(fields) = element.as_ref() else { return Ok(Value::Map { entries, sorted }); };
            let mut typed = |name: &str, value| match fields.get(name) {
                Some(ty) => with_declared_integers(value, ty, members),
                None => Ok(value),
            };
            let entries = entries.into_iter().map(|(key, value)| Ok((typed("key", key)?, typed("value", value)?))).collect::<Result<_>>()?;
            Value::Map { entries, sorted }
        }
        (LogicalType::Struct(types), Value::Struct(fields)) => Value::Struct(fields.into_iter().map(|(name, value)| {
            let value = match types.get(&name) {
                Some(ty) => with_declared_integers(value, ty, members)?,
                None => value,
            };
            Ok((name, value))
        }).collect::<Result<_>>()?),
        (_, value) => value,
    })
}

/// The leg of a union that `value` is written in: the widest integer type for an integer, and for a list, a map or a record the
/// leg of its form.
fn declared_leg<'a>(value: &Value, legs: impl Iterator<Item = &'a LogicalType> + Clone) -> Option<&'a LogicalType> {
    let own = value.logical_type();
    if legs.clone().any(|leg| *leg == own) { return None; }
    match &own {
        own if rtdb_lang::is_signed_integer(own) => [ScalarType::I64, ScalarType::I32, ScalarType::I16, ScalarType::I8].into_iter()
            .find_map(|scalar| legs.clone().find(|leg| **leg == LogicalType::Scalar(scalar.clone()))),
        LogicalType::List { kind, .. } => legs.clone().find(|leg| matches!(leg, LogicalType::List { kind: other, .. } if other == kind)),
        LogicalType::Struct(_) => legs.clone().find(|leg| matches!(leg, LogicalType::Struct(_))),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
