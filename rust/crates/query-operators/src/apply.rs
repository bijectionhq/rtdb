use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    Column, ColumnBatch, captured_list_child, copyable, pack_evaluated_column, plain_scalar,
    retain_array, size_error, stable_read_layout,
};
use rtdb_plan::Schema;
use rtdb_value::{error::Result, logical::LogicalType};

use crate::invalid;

fn admit(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let lease = Arc::get_mut(reservation).expect("Apply owns its construction reservation");
    lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)
}

pub fn document_batch(
    batch: &ColumnBatch,
    positions: &[usize],
    schema: &Schema,
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let base = rtdb_plan::schema_allocation_bound(schema)?;
    let mut reservation = memory.reserve(base)?;
    let (fields, arrays, fallback) = match document_fields(batch, positions, schema, &mut reservation, memory)? {
        Some((fields, arrays)) => (fields.into(), arrays, None),
        None => {
            Arc::get_mut(&mut reservation).expect("Apply owns its document reservation").shrink_to(base)?;
            let projection = rtdb_columnar::gather::project_columns(batch, positions, rtdb_columnar::gather::SelectionCustody::Copy, memory)?;
            let output = crate::result::column_batch(schema, memory, projection)?;
            (output.batch().schema_ref().fields().clone(), output.batch().columns().to_vec(), Some(Arc::clone(output.reservation())))
        }
    };
    let record = StructArray::try_new_with_length(fields, arrays, None, batch.len)
        .map_err(|error| invalid("apply-document", error))?;
    let field = Arc::new(ArrowField::new("doc", record.data_type().clone(), false));
    let logical = rtdb_columnar::from_field(&field)?;
    admit(&mut reservation, field.size().checked_add(logical.retained_bytes()?).ok_or_else(size_error)?)?;
    if let Some(fallback) = fallback {
        reservation = memory.reserve_with_backing(0, [reservation, fallback].into_iter())?;
    }
    Ok(ColumnBatch::sharing(
        vec![Column::Arrow { array: Arc::new(record), field, logical: Some(logical) }],
        batch.len,
        reservation,
    ))
}

fn document_fields(
    batch: &ColumnBatch,
    positions: &[usize],
    schema: &Schema,
    reservation: &mut Arc<MemoryReservation>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<(Vec<ArrowField>, Vec<ArrayRef>)>> {
    let mut fields = Vec::with_capacity(positions.len());
    let mut arrays = Vec::with_capacity(positions.len());
    let mut all_declared_layouts = None;
    for (&position, output) in positions.iter().zip(schema.fields()) {
        let owner = batch.column_reservation(position);
        let (array, field, logical, custody) = match &batch.columns[position] {
            Column::Arrow { array, field, logical } => {
                (Arc::clone(array), Arc::clone(field), logical.clone(), Arc::clone(owner))
            }
            Column::Selected(selected) => {
                if let Some(((array, field, logical, custody), rows)) = selected.contiguous_source(0..batch.len) {
                    let array = if rows.len() == array.len() {
                        Arc::clone(array)
                    } else {
                        array.slice(rows.start, rows.len())
                    };
                    (array, Arc::clone(field), logical.clone(), Arc::clone(custody.as_ref().unwrap_or(owner)))
                } else {
                    match selected.uniform_fragment_vector(0..batch.len, memory)? {
                        Some(((array, field, logical), charge)) => (array, field, logical, charge),
                        None => return Ok(None),
                    }
                }
            }
            Column::Values(values) => {
                let (column, charge) = pack_evaluated_column(values, memory)?;
                let Column::Arrow { array, field, logical } = column else {
                    return Ok(None);
                };
                (array, field, logical, charge)
            }
        };
        let compatible = match logical.as_ref() {
            Some(ty) => *ty != LogicalType::Nothing && stable_read_layout(ty, &field),
            None => *all_declared_layouts.get_or_insert_with(|| positions.iter().zip(schema.fields()).all(|(&position, output)| {
                let (array, field, logical, mut rows) = match &batch.columns[position] {
                    Column::Arrow { array, field, logical } if array.len() == batch.len => (array, field, logical, 0..batch.len),
                    Column::Selected(selected) => {
                        let Some(((array, field, logical, _), rows)) = selected.contiguous_source(0..batch.len)
                            else { return false; };
                        (array, field, logical, rows)
                    }
                    _ => return false,
                };
                field.metadata().is_empty() && array.data_type() == field.data_type()
                    && (field.is_nullable() || array.null_count() == 0 || rows.all(|row| array.is_valid(row)))
                    && logical.as_ref().is_none_or(|ty| *ty == output.data_type)
                    && (plain_scalar(&output.data_type).is_some_and(copyable)
                        || matches!(field.data_type(), DataType::List(child) | DataType::FixedSizeList(child, _)
                            if captured_list_child(child)))
                    && stable_read_layout(&output.data_type, field)
                    && rtdb_columnar::to_field(field.name(), &output.data_type).is_ok_and(|declared| declared == **field)
            })),
        };
        if !compatible {
            return Ok(None);
        }
        let descriptors = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
        let bytes =
            descriptors.checked_add(field.size()).and_then(|bytes| bytes.checked_mul(4)).ok_or_else(size_error)?;
        admit(reservation, bytes)?;
        arrays.push(retain_array(array, &custody)?);
        fields.push(field.as_ref().clone().with_name(output.name.clone()));
    }
    Ok(Some((fields, arrays)))
}

