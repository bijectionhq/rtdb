use std::{mem::size_of, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::Field as ArrowField;
use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, Column, ColumnBatch, ordinal_column, pack_evaluated_column, poll_nested_batch, size_error};
use rtdb_plan::OrdinalityScope;
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, value::Value};

use crate::invalid;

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

pub struct ListCursor<W> {
    values: Vec<Value>,
    offset: usize,
    page_rows: usize,
    context: Arc<W>,
}

impl<W: BatchWork + Send + 'static> ListCursor<W> {
    pub fn from_values(values: Vec<Value>, page_rows: usize, context: Arc<W>) -> Self {
        Self {
            values,
            offset: 0,
            page_rows: page_rows.max(1),
            context,
        }
    }
}

#[async_trait]
impl<W: BatchWork + Send + 'static> BatchCursor for ListCursor<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        if self.offset >= self.values.len() {
            return Ok(None);
        }
        let end = (self.offset + self.page_rows).min(self.values.len());
        let slice = &self.values[self.offset..end];
        self.offset = end;
        let memory = self.context.memory();
        let mut output = ColumnBatch::settled(
            Vec::new(),
            slice.len(),
            memory.reserve(256)?,
        )?;
        let (column, charge) = pack_evaluated_column(slice, memory)?;
        output.append_column(column, charge, memory)?;
        Ok(Some(output))
    }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        self.context.check_cancelled()?;
        let remaining = self.values.len().saturating_sub(self.offset);
        let complete_pages = (rows as usize / self.page_rows).min(remaining / self.page_rows);
        let skipped = complete_pages * self.page_rows;
        self.offset += skipped;
        Ok(skipped as u64)
    }
}

fn ordinality_overflow() -> Anomaly {
    invalid(crate::errors::ORDINALITY_OVERFLOW, "Row ordinality exceeds the signed 64-bit range")
}

pub struct BatchOrdinality<W> {
    input: BoxBatchCursor,
    context: Arc<W>,
    name: String,
    relation_rows: Option<i64>,
}

impl<W: BatchWork + Send + 'static> BatchOrdinality<W> {
    pub fn new(
        input: BoxBatchCursor,
        name: String,
        scope: OrdinalityScope,
        context: Arc<W>,
    ) -> Self {
        Self {
            input,
            context,
            name,
            relation_rows: (scope == OrdinalityScope::Relation).then_some(0),
        }
    }
}

#[async_trait]
impl<W: BatchWork + Send + 'static> BatchCursor for BatchOrdinality<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        let Some(mut batch) = poll_nested_batch(self.input.as_mut()).await? else {
            return Ok(None);
        };
        let length = i64::try_from(batch.len).map_err(|_| ordinality_overflow())?;
        let previous = self.relation_rows.unwrap_or(0);
        let end = previous.checked_add(length).ok_or_else(ordinality_overflow)?;
        let start = if length == 0 { end } else { previous + 1 };
        let (column, reservation) =
            ordinal_column(batch.len, start, &self.name, self.context.as_ref())?;
        batch.append_column(column, reservation, self.context.memory())?;
        if let Some(rows) = &mut self.relation_rows {
            *rows = end;
        }
        Ok(Some(batch))
    }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        let skipped = self.input.skip_complete_pages(rows)?;
        if let Some(rows) = &mut self.relation_rows {
            let skipped = i64::try_from(skipped).map_err(|_| ordinality_overflow())?;
            *rows = rows.checked_add(skipped).ok_or_else(ordinality_overflow)?;
        }
        Ok(skipped)
    }
}
