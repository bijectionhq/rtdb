use std::sync::Arc;

use arrow_array::{ArrayRef, NullArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef};
use rtdb_columnar::{FundedBatch, FundedColumn, to_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::Schema;
use rtdb_value::{error::{Anomaly, Result}, errors::OVERFLOW_ERROR, logical::{LogicalType, ScalarType}, value::Value};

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
            let field = &logical.fields()[index];
            let ty = if defer(index) { 0 } else { field.data_type.retained_bytes()? };
            ty.checked_add(field.name.len()).and_then(|size| size.checked_mul(8))
                .and_then(|size| size.checked_add(1024))
                .and_then(|size| size.checked_add(bytes)).ok_or_else(overflow)
        })?;
        let mut reservation = memory.reserve(bound)?;
        let fields = indices.map(|index| {
            let field = &logical.fields()[index];
            if defer(index) { Ok(ArrowField::new(&field.name, DataType::Null, true)) }
            else { to_field(&field.name, &field.data_type) }
        }).collect::<Result<Vec<_>>>()?;
        let schema = Arc::new(ArrowSchema::new(fields));
        let bytes = schema.fields().iter().try_fold(256usize, |bytes, field| {
            field.size().checked_add(32).and_then(|size| size.checked_add(bytes)).ok_or_else(overflow)
        })?;
        Arc::get_mut(&mut reservation).expect("Result schema construction owns its reservation").shrink_to(bytes)?;
        Ok(Self { schema, reservation })
    }

    pub fn cached<'a>(
        cache: &'a mut Option<Self>, logical: &Schema, memory: &Arc<MemoryBudget>,
    ) -> Result<&'a Self> {
        if cache.is_none() {
            *cache = Some(Self::new(logical, 0..logical.len(), &|_| false, memory)?);
        }
        Ok(cache.as_ref().expect("Result schema is initialized"))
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
        let index = indices.next().expect("Each output field has an input column");
        let (array, scratch, funding) = if defer(index) {
            let scratch = memory.reserve(256)?;
            (Arc::new(NullArray::new(batch.len)) as ArrayRef, scratch, EmittedFunding::Copy)
        } else {
            emit_result_column(batch, index, &schema.fields()[index].data_type, field, false, memory)?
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
            page.absorb(Arc::get_mut(&mut residual).expect("result column residual has a single owner"))?;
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
    let page = Arc::get_mut(&mut reservation).expect("Output batch construction owns its reservation");
    let columns = fields.iter().map(|field| emit(field, page)).collect::<Result<Vec<_>>>()?;
    arrow.funded_batch_with_page_reservation(columns, rows, reservation, memory)
}

fn emit_result_column<'a>(
    batch: &'a ColumnBatch, source: usize, logical: &LogicalType, layout: &ArrowField,
    selected_probe: bool, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>, EmittedFunding<'a>)> {
    let column = &batch.columns[source];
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
    // Arithmetic can widen a row to I64 even when the final value fits the declared INTEGER.
    let target = match logical {
        LogicalType::Maybe(inner) => inner.as_ref(),
        other => other,
    };
    let (array, scratch) = rtdb_columnar::copy_evaluated_cells(logical, batch.len, memory,
        |row| column.bound(row), |row| match (target, column.value(row)?) {
            (LogicalType::Scalar(ScalarType::I32), Value::I64(n)) => i32::try_from(n)
                .map(Value::I32)
                .map_err(|_| Anomaly::from_code(OVERFLOW_ERROR, "data exception - overflow error")),
            (_, value) => Ok(value),
        })?;
    Ok((array, scratch, EmittedFunding::Copy))
}

#[cfg(test)]
mod tests;
