use std::{mem::size_of, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::Field as ArrowField;
use async_trait::async_trait;
use rtdb_budget::{allocation::{AllocationScope, checked_mul}, memory::MemoryReservation};
use rtdb_eval::Program;
use rtdb_lang::series::Series;
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, Column, ColumnBatch, ordinal_column, ordinal_column_by, pack_evaluated_column, poll_nested_batch, size_error};
use rtdb_plan::OrdinalityScope;
use rtdb_value::{error::{Anomaly, Result}, logical::LogicalType, value::Value};

use crate::{expression_execution::ExpressionExecution, invalid};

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

enum ListSource {
    Values(Vec<Value>),
    Packed { array: ArrayRef, field: Arc<ArrowField>, backing: Arc<MemoryReservation> },
    Expressions { cells: Vec<Program>, execution: ExpressionExecution },
    Series(Series),
}

pub struct ListCursor<W> {
    source: ListSource,
    _reservation: Option<Arc<MemoryReservation>>,
    offset: usize,
    page_rows: usize,
    context: Arc<W>,
}

impl<W: BatchWork + Send + 'static> ListCursor<W> {
    pub fn from_values(values: Vec<Value>, reservation: Option<Arc<MemoryReservation>>, page_rows: usize, context: Arc<W>) -> Self {
        Self { source: ListSource::Values(values), _reservation: reservation, offset: 0, page_rows: page_rows.max(1), context }
    }

    pub fn from_packed(array: ArrayRef, field: Arc<ArrowField>, backing: Arc<MemoryReservation>, page_rows: usize, context: Arc<W>) -> Self {
        Self { source: ListSource::Packed { array, field, backing }, _reservation: None, offset: 0, page_rows: page_rows.max(1), context }
    }

    pub fn from_series(source: Series, reservation: Option<Arc<MemoryReservation>>, page_rows: usize, context: Arc<W>) -> Self {
        Self { source: ListSource::Series(source), _reservation: reservation, offset: 0, page_rows: page_rows.max(1), context }
    }

    pub fn from_expressions(cells: Vec<Program>, execution: ExpressionExecution, reservation: Option<Arc<MemoryReservation>>, page_rows: usize, context: Arc<W>) -> Self {
        Self { source: ListSource::Expressions { cells, execution }, _reservation: reservation, offset: 0, page_rows: page_rows.max(1), context }
    }
}

#[async_trait]
impl<W: BatchWork + Send + 'static> BatchCursor for ListCursor<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        let memory = self.context.memory();
        let (column, charge, len) = match &mut self.source {
            ListSource::Values(values) => {
                let end = self.offset.saturating_add(self.page_rows).min(values.len());
                let slice = &values[self.offset..end];
                if slice.is_empty() { return Ok(None); }
                let (column, charge) = pack_evaluated_column(slice, memory)?;
                (column, charge, slice.len())
            }
            ListSource::Packed { array, field, backing } => {
                let len = (array.len() - self.offset).min(self.page_rows);
                if len == 0 { return Ok(None); }
                let reservation = memory.reserve(512)?;
                let page = batch_from_packed_list(array.slice(self.offset, len), Arc::clone(field), reservation, Some(Arc::clone(backing)))?;
                self.offset += len;
                return Ok(Some(page));
            }
            ListSource::Expressions { cells, execution } => {
                let end = self.offset.saturating_add(self.page_rows).min(cells.len());
                let page = &cells[self.offset..end];
                if page.is_empty() { return Ok(None); }
                let scope = AllocationScope::new(memory)?;
                scope.reserve(checked_mul(page.len(), size_of::<Value>())?)?;
                let mut values = Vec::new();
                values.try_reserve_exact(page.len()).map_err(|_| size_error())?;
                for (index, cell) in page.iter().enumerate() {
                    self.context.check_cancelled_at(index)?;
                    values.push(execution.evaluate_invocation(&scope, cell, &[]).await?);
                }
                let (column, charge) = pack_evaluated_column(&values, memory)?;
                (column, charge, values.len())
            }
            ListSource::Series(Series::Null) => return Ok(None),
            ListSource::Series(Series::Integer(series)) => {
                let len = (series.row_count() - self.offset).min(self.page_rows);
                if len == 0 { return Ok(None); }
                let (column, charge) = ordinal_column_by(len, "value", self.context.as_ref(), |index| series.at(self.offset + index))?;
                (column, charge, len)
            }
            ListSource::Series(Series::Temporal(series)) => {
                let scope = AllocationScope::new(memory)?;
                let cap = self.page_rows.min(i32::MAX as usize);
                scope.reserve(checked_mul(cap, size_of::<Value>())?)?;
                let mut values = Vec::new();
                values.try_reserve_exact(cap).map_err(|_| size_error())?;
                while values.len() < cap {
                    self.context.check_cancelled_at(values.len())?;
                    let Some(value) = series.next_value(&scope)? else { break; };
                    values.push(value);
                }
                if values.is_empty() { return Ok(None); }
                let (column, charge) = pack_evaluated_column(&values, memory)?;
                (column, charge, values.len())
            }
        };
        self.offset += len;
        let mut output = ColumnBatch::settled(Vec::new(), len, memory.reserve(256)?)?;
        output.append_column(column, charge, memory)?;
        Ok(Some(output))
    }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        self.context.check_cancelled()?;
        let (remaining, indexed) = match &self.source {
            ListSource::Values(values) => (values.len() - self.offset, false),
            ListSource::Packed { array, .. } => (array.len() - self.offset, false),
            ListSource::Series(Series::Integer(series)) => (series.row_count() - self.offset, true),
            ListSource::Expressions { .. } | ListSource::Series(_) => return Ok(0),
        };
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        // A known terminal page still counts as a complete page for an indexed series.
        let skipped = if indexed && rows >= remaining { remaining }
            else { rows.min(remaining) / self.page_rows * self.page_rows };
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
