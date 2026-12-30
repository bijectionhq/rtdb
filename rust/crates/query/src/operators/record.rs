use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::Field;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{ArrowVector, Column, ColumnBatch, size_error, stable_read_layout};
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType};

use super::{batch_shape, invalid};

#[path = "record_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod record_step;

/// Who holds the arrays of a record while it lives.
#[derive(Clone, Copy)]
enum RecordCustody {
    /// The caller, which keeps the input batch for the lifetime of the record.
    Borrowed,
    /// The record itself.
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
    -> Result<Option<(RecordBatch, Arc<MemoryReservation>)>> {
    if !record_step::one_field_each(batch.columns.len(), schema.len()) { return Ok(None); }
    let opening = record_step::opening_charge(rtdb_plan::schema_allocation_bound(schema)?).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(opening)?;
    let mut fields = Vec::with_capacity(batch.columns.len());
    let mut arrays = Vec::with_capacity(batch.columns.len());
    for (column, output) in batch.columns.iter().zip(schema.fields()) {
        let Some(((array, field, _), scratch)) = carried_vector(column, batch.len, memory)? else { return Ok(None); };
        charge_column(super::sole(&mut reservation)?, custody, &array, &field, scratch)?;
        fields.push(field.as_ref().clone().with_name(output.name.clone()));
        arrays.push(array);
    }
    Ok(Some((assembled(fields, arrays, batch.len)?, reservation)))
}

/// The one vector of a column, with the reservation of a gathered one. None where a record can't carry the column.
fn carried_vector(column: &Column, rows: usize, memory: &Arc<MemoryBudget>)
    -> Result<Option<(ArrowVector, Option<Arc<MemoryReservation>>)>> {
    let vector = match column {
        Column::Arrow { array, field, logical } => record_step::direct((Arc::clone(array), Arc::clone(field), logical.clone())),
        Column::Selected(selected) => selected.uniform_fragment_vector(0..rows, memory)?
            .map(|(vector, scratch)| record_step::gathered(vector, scratch)),
    };
    Ok(vector.filter(|((_, field, logical), _)| {
        let description = logical.as_ref().map(|ty| (*ty == LogicalType::Nothing, stable_read_layout(ty, field)));
        record_step::is_carried(description)
    }))
}

fn charge_column(lease: &mut MemoryReservation, custody: RecordCustody, array: &ArrayRef, field: &Field,
    scratch: Option<Arc<MemoryReservation>>) -> Result<()> {
    let (bytes, retained) = match custody {
        RecordCustody::Borrowed => record_step::borrowed_charge(field.size(), scratch),
        RecordCustody::Owned => record_step::owned_charge(field.size(), array.get_array_memory_size()),
    }.ok_or_else(size_error)?;
    if let Some(mut retained) = retained { lease.absorb(super::sole(&mut retained)?)?; }
    lease.extend(bytes)
}

fn assembled(fields: Vec<Field>, arrays: Vec<ArrayRef>, rows: usize) -> Result<RecordBatch> {
    let options = RecordBatchOptions::new().with_row_count(record_step::row_count(rows));
    RecordBatch::try_new_with_options(Arc::new(arrow_schema::Schema::new(fields)), arrays, &options)
        .map_err(|error| invalid(super::errors::SPILL_LAYOUT, error.to_string()))
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_borrowed_fragments_retain_scratch() {
    assert!(record_step::one_field_each(0, 0));
    assert!(!record_step::one_field_each(0, 1));
    assert_eq!(record_step::row_count(23), Some(23));
    assert_eq!(record_step::opening_charge(usize::MAX - 8192), Some(usize::MAX));
    assert_eq!(record_step::opening_charge(usize::MAX - 8191), None);
    let (_, direct) = record_step::direct::<_, u8>(7).unwrap();
    assert_eq!(record_step::borrowed_charge(13, direct), Some((13, None)));
    let (_, scratch) = record_step::gathered(7, 11);
    assert_eq!(record_step::borrowed_charge(13, scratch), Some((13, Some(11))));
    assert_eq!(record_step::owned_charge::<u8>(13, 17), Some((30, None)));
    assert_eq!(record_step::owned_charge::<u8>(1, usize::MAX), None);
}
