use std::sync::Arc;

use arrow_array::RecordBatch;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{Column, ColumnBatch, pack_evaluated_column, size_error, stable_read_layout};
use rtdb_value::{error::Result, logical::LogicalType};

use crate::invalid;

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
    let mut reservation = memory.reserve(rtdb_plan::schema_allocation_bound(schema)?.checked_add(8192).ok_or_else(size_error)?)?;
    let mut fields = Vec::with_capacity(batch.columns.len());
    let mut arrays = Vec::with_capacity(batch.columns.len());
    for (column, output) in batch.columns.iter().zip(schema.fields()) {
        let (vector, scratch) = match column {
            Column::Arrow { array, field, logical } => ((Arc::clone(array), Arc::clone(field), logical.clone()), None),
            Column::Selected(selected) => match selected.uniform_fragment_vector(0..batch.len, memory)? {
                Some((vector, scratch)) => (vector, Some(scratch)),
                None => return Ok(None),
            },
            Column::Values(values) => {
                let (column, scratch) = pack_evaluated_column(values, memory)?;
                let Column::Arrow { array, field, logical } = column else { return Ok(None); };
                ((array, field, logical), Some(scratch))
            }
        };
        let (array, field, logical) = vector;
        if !logical.as_ref().is_some_and(|logical| *logical != LogicalType::Nothing && stable_read_layout(logical, &field)) {
            return Ok(None);
        }
        let lease = Arc::get_mut(&mut reservation).expect("The record owns its reservation");
        let bytes = match custody {
            RecordCustody::Borrowed => {
                // The caller holds the input batch for the lifetime of the borrowed record.
                if let Some(mut scratch) = scratch {
                    lease.absorb(Arc::get_mut(&mut scratch).expect("A newly packed vector owns its reservation"))?;
                }
                field.size()
            }
            RecordCustody::Owned => array.get_array_memory_size().checked_add(field.size()).ok_or_else(size_error)?,
        };
        lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)?;
        fields.push(field.as_ref().clone().with_name(output.name.clone()));
        arrays.push(array);
    }
    let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.len));
    let schema = Arc::new(arrow_schema::Schema::new(fields));
    let batch = arrow_array::RecordBatch::try_new_with_options(schema, arrays, &options).map_err(|error| invalid("spill-layout", error))?;
    Ok(Some((batch, reservation)))
}

