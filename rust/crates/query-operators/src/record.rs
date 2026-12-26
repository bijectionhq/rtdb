use std::sync::Arc;

use arrow_array::RecordBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{Column, ColumnBatch, size_error, stable_read_layout};
use rtdb_value::{error::Result, logical::LogicalType};

use crate::invalid;
use crate::batch_shape::{RecordCharge, record_charge, record_header, record_layout};

#[derive(Clone, Copy)]
enum RecordCustody {
    Borrowed,
    Owned,
}

pub fn owned_record(batch: &ColumnBatch, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>)
    -> Result<Option<(RecordBatch, Arc<MemoryReservation>)>> {
    physical_record(batch, schema, memory, RecordCustody::Owned)
}

pub fn with_borrowed_record(batch: &ColumnBatch, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>,
    write: impl FnOnce(&RecordBatch) -> Result<()>) -> Result<bool> {
    let Some((record, _scratch)) = physical_record(batch, schema, memory, RecordCustody::Borrowed)? else { return Ok(false); };
    write(&record)?;
    Ok(true)
}

fn physical_record(batch: &ColumnBatch, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>, custody: RecordCustody)
    -> Result<Option<(arrow_array::RecordBatch, Arc<MemoryReservation>)>> {
    if batch.columns.len() != schema.len() { return Ok(None); }
    let header = record_header(rtdb_plan::schema_allocation_bound(schema)?).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(header)?;
    let mut fields = Vec::with_capacity(batch.columns.len());
    let mut arrays = Vec::with_capacity(batch.columns.len());
    for (column, output) in batch.columns.iter().zip(schema.fields()) {
        let (vector, scratch) = match column {
            Column::Arrow { array, field, logical } => ((Arc::clone(array), Arc::clone(field), logical.clone()), None),
            Column::Selected(selected) => match selected.uniform_fragment_vector(0..batch.len, memory)? {
                Some((vector, scratch)) => (vector, Some(scratch)),
                None => return Ok(None),
            },
        };
        let (array, field, logical) = vector;
        let description = logical.as_ref().map(|ty| (*ty == LogicalType::Nothing, stable_read_layout(ty, &field)));
        if !record_layout(description) { return Ok(None); }
        let lease = crate::sole(&mut reservation)?;
        let charge = match custody {
            RecordCustody::Borrowed => RecordCharge::Borrowed(scratch),
            RecordCustody::Owned => RecordCharge::Owned(array.get_array_memory_size()),
        };
        let (bytes, retained) = record_charge(field.size(), charge).ok_or_else(size_error)?;
        if let Some(mut retained) = retained { lease.absorb(crate::sole(&mut retained)?)?; }
        lease.extend(bytes)?;
        fields.push(field.as_ref().clone().with_name(output.name.clone()));
        arrays.push(array);
    }
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.len));
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    let batch = arrow_array::RecordBatch::try_new_with_options(schema, arrays, &options).map_err(|error| invalid(crate::errors::SPILL_LAYOUT, error.to_string()))?;
    Ok(Some((batch, reservation)))
}

