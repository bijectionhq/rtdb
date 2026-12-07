use std::sync::Arc;

use arrow_array::{ArrayRef, NullArray, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef};
use rtdb_columnar::{OwnedBatch, ResultArrayFunding, retain_result_array, to_field};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::Schema;
use rtdb_value::{logical::LogicalType, error::Result};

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

    pub fn own_batch(&self, arrays: Vec<ArrayRef>, count: usize, reservation: Arc<MemoryReservation>) -> Result<OwnedBatch> {
        let options = RecordBatchOptions::new().with_row_count(Some(count));
        let batch = RecordBatch::try_new_with_options(Arc::clone(&self.schema), arrays, &options)
            .map_err(|error| invalid("output-arrow", error))?;
        Ok(OwnedBatch::with_reservation(batch, reservation)?.with_schema_reservation(Arc::clone(&self.reservation)))
    }

    pub fn new(
        logical: &Schema, indices: impl Iterator<Item = usize> + Clone, defer: &impl Fn(usize) -> bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let overflow = || invalid("batch-size", "Output schema allocation bound overflow");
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
    if batch.columns.len() != schema.len() { return Err(invalid("row-width", "Operator output differs from its declared schema")); }
    Ok(())
}

pub fn column_batch(schema: &Schema, memory: &Arc<MemoryBudget>, batch: ColumnBatch) -> Result<OwnedBatch> {
    check_output_width(schema, &batch)?;
    let arrow = ResultArrowSchema::new(schema, 0..schema.len(), &|_| false, memory)?;
    cached_column_batch(schema, &arrow, memory, batch)
}

pub fn cached_column_batch(
    schema: &Schema, arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, batch: ColumnBatch,
) -> Result<OwnedBatch> {
    emit_columns(schema, arrow, memory, &batch, &|_| false)
}

fn emit_columns(
    schema: &Schema, arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, batch: &ColumnBatch,
    defer: &impl Fn(usize) -> bool,
) -> Result<OwnedBatch> {
    let mut indices = 0..schema.len();
    emit_result_page(arrow, memory, batch.len, |field, page| {
        let index = indices.next().expect("Each output field has an input column");
        let (array, scratch, funding) = if defer(index) {
            let scratch = memory.reserve(256)?;
            (Arc::new(NullArray::new(batch.len)) as ArrayRef, scratch, ResultArrayFunding::Copy)
        } else {
            emit_result_column(batch, index, &schema.fields()[index].data_type, field, false, memory)?
        };
        retain_result_array(array, scratch, funding, page, &arrow.reservation)
    })
}

fn emit_result_page(
    arrow: &ResultArrowSchema, memory: &Arc<MemoryBudget>, rows: usize,
    mut emit: impl FnMut(&ArrowField, &mut MemoryReservation) -> Result<ArrayRef>,
) -> Result<OwnedBatch> {
    let overflow = || invalid("batch-size", "Output batch allocation bound overflow");
    let fields = arrow.schema.fields();
    let bytes = fields.len().checked_mul(std::mem::size_of::<ArrayRef>())
        .and_then(|bytes| bytes.checked_add(std::mem::size_of::<OwnedBatch>() + 256)).ok_or_else(overflow)?;
    let mut reservation = memory.reserve(bytes)?;
    let page = Arc::get_mut(&mut reservation).expect("Output batch construction owns its reservation");
    let arrays = fields.iter().map(|field| emit(field, page)).collect::<Result<Vec<_>>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    let output = RecordBatch::try_new_with_options(Arc::clone(&arrow.schema), arrays, &options).map_err(|error| invalid("output-arrow", error))?;
    Ok(OwnedBatch::with_funded_columns(output, reservation).with_schema_reservation(Arc::clone(&arrow.reservation)))
}

fn emit_result_column<'a>(
    batch: &'a ColumnBatch, source: usize, logical: &LogicalType, layout: &ArrowField,
    selected_probe: bool, memory: &Arc<MemoryBudget>,
) -> Result<(ArrayRef, Arc<MemoryReservation>, ResultArrayFunding<'a>)> {
    let column = &batch.columns[source];
    if let Column::Arrow { logical: Some(_), .. } = column {
        let bound = layout.size().checked_mul(4).and_then(|bytes| bytes.checked_add(512))
            .ok_or_else(|| invalid("batch-size", "Output batch allocation bound overflow"))?;
        let scratch = memory.reserve(bound)?;
        if let Some(array) = rtdb_columnar::conform_column(column, logical, layout) {
            return Ok((array, scratch, ResultArrayFunding::Shared(batch.column_reservation(source))));
        }
    }
    let relayout = if selected_probe {
        rtdb_columnar::relayout_spatial_probe_output(column, logical, layout, memory)
    } else {
        rtdb_columnar::relayout_output(column, logical, layout, memory)
    };
    if let Some((array, scratch)) = relayout? {
        let funding = match column {
            Column::Arrow { array, .. } => ResultArrayFunding::Relayout(array, batch.column_reservation(source)),
            _ => ResultArrayFunding::Copy,
        };
        return Ok((array, scratch, funding));
    }
    if let Some((array, scratch)) = column.relayout_floats(batch.len, layout, memory)? {
        return Ok((array, scratch, ResultArrayFunding::Copy));
    }
    // The full writer still determines error order and reports original row positions.
    if let Column::Selected(selected) = column
        && let Ok(Some((array, scratch))) = selected.copy_mixed_result(column, logical, layout, memory)
    {
        return Ok((array, scratch, ResultArrayFunding::Copy));
    }
    let (array, scratch) = rtdb_columnar::copy_evaluated_cells(logical, batch.len, memory,
        |row| column.bound(row), |row| column.value(row))?;
    Ok((array, scratch, ResultArrayFunding::Copy))
}

#[cfg(test)]
mod tests;
