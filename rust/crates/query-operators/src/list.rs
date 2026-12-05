use std::{mem::size_of, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::Field as ArrowField;
use rtdb_budget::memory::MemoryReservation;
use rtdb_query_columnar::{Column, ColumnBatch, size_error};
use rtdb_value::{logical::LogicalType, error::Result};

pub fn batch_from_packed_list(
    array: ArrayRef, field: Arc<ArrowField>, mut reservation: Arc<MemoryReservation>,
    backing: Option<Arc<MemoryReservation>>,
) -> Result<ColumnBatch> {
    let shared_bytes = if backing.is_some() { array.get_buffer_memory_size() } else { 0 };
    let base = array.get_array_memory_size().checked_sub(shared_bytes)
        .and_then(|bytes| bytes.checked_add(size_of::<Column>() + 256)).ok_or_else(size_error)?;
    let occupied = |field: &ArrowField| base.checked_add(field.size()).ok_or_else(size_error);
    let lease = Arc::get_mut(&mut reservation).expect("A packed list page owns its reservation");
    let field = if field.name() == "value" {
        field
    } else {
        let bound = occupied(&field)?
            .checked_add(field.size()).and_then(|bytes| bytes.checked_add(64)).ok_or_else(size_error)?;
        if bound > lease.bytes() { lease.grow_to(bound)?; }
        Arc::new(Arc::unwrap_or_clone(field).with_name("value"))
    };
    let metadata_bound = occupied(&field)?.checked_add(field.size().checked_mul(8).ok_or_else(size_error)?)
        .ok_or_else(size_error)?;
    let logical = if metadata_bound <= lease.bytes() || lease.grow_to(metadata_bound).is_ok() {
        rtdb_columnar::from_field(&field).ok().filter(|ty| {
            *ty != LogicalType::Nothing && rtdb_columnar::execution_type(ty) == *ty
        })
    } else {
        None
    };
    let retained = occupied(&field)?
        .checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?).ok_or_else(size_error)?;
    if retained > lease.bytes() { lease.grow_to(retained)?; } else { lease.shrink_to(retained)?; }
    let reservation = match backing {
        Some(backing) => reservation.budget().reserve_with_backing(0, [Arc::clone(&reservation), backing].into_iter())?,
        None => reservation,
    };
    let len = array.len();
    Ok(ColumnBatch::sharing(vec![Column::Arrow { array, field, logical }], len, reservation))
}
