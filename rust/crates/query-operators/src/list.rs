#[path = "list_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod list_step;
use list_step as step;

use std::{mem::size_of, sync::Arc};

use arrow_array::ArrayRef;
use arrow_schema::Field as ArrowField;
use async_trait::async_trait;
use rtdb_budget::{allocation::{AllocationScope, checked_mul}, memory::{MemoryBudget, MemoryReservation}};
use rtdb_eval::Program;
use rtdb_lang::series::{IntegerSeries, Series, TemporalSeries};
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, Column, ColumnBatch, ordinal_column, ordinal_column_by, pack_evaluated_column, poll_nested_batch, size_error};
use rtdb_plan::OrdinalityScope;
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use crate::{expression_execution::ExpressionExecution, invalid, row_slice::{page_end, page_width}};

pub fn batch_from_packed_list(
    array: ArrayRef, field: Arc<ArrowField>, mut reservation: Arc<MemoryReservation>,
    backing: Option<Arc<MemoryReservation>>,
) -> Result<ColumnBatch> {
    let shared_bytes = if backing.is_some() { array.get_buffer_memory_size() } else { 0 };
    let base = step::base_bytes(array.get_array_memory_size(), shared_bytes, size_of::<Column>() + 256)
        .ok_or_else(size_error)?;
    let occupied = |field: &ArrowField| step::occupied_bytes(base, field.size()).ok_or_else(size_error);
    let lease = crate::sole(&mut reservation)?;
    let field = if field.name() == "value" {
        field
    } else {
        let bound = step::rename_bound(occupied(&field)?, field.size()).ok_or_else(size_error)?;
        lease.cover(bound)?;
        Arc::new(Arc::unwrap_or_clone(field).with_name("value"))
    };
    let metadata_bound = step::metadata_bound(occupied(&field)?, field.size()).ok_or_else(size_error)?;
    let logical = if lease.cover(metadata_bound).is_ok() { packed_type(&field) } else { None };
    let retained = step::retained_bytes(occupied(&field)?, logical.as_ref().map(LogicalType::retained_bytes).transpose()?)
        .ok_or_else(size_error)?;
    lease.settle_to(retained)?;
    let reservation = match backing {
        Some(backing) => reservation.budget().reserve_with_backing(0, [Arc::clone(&reservation), backing].into_iter())?,
        None => reservation,
    };
    let len = array.len();
    Ok(ColumnBatch::sharing(vec![Column::Arrow { array, field, logical }], len, reservation))
}

fn packed_type(field: &ArrowField) -> Option<LogicalType> {
    rtdb_columnar::from_field(field).ok().filter(|ty| {
        *ty != LogicalType::Nothing && rtdb_columnar::execution_type(ty) == *ty
    })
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
        Self { source: ListSource::Values(values), _reservation: reservation, offset: 0, page_rows: page_width(page_rows), context }
    }

    pub fn from_packed(array: ArrayRef, field: Arc<ArrowField>, backing: Arc<MemoryReservation>, page_rows: usize, context: Arc<W>) -> Self {
        Self { source: ListSource::Packed { array, field, backing }, _reservation: None, offset: 0, page_rows: page_width(page_rows), context }
    }

    pub fn from_series(source: Series, reservation: Option<Arc<MemoryReservation>>, page_rows: usize, context: Arc<W>) -> Self {
        Self { source: ListSource::Series(source), _reservation: reservation, offset: 0, page_rows: page_width(page_rows), context }
    }

    pub fn from_expressions(cells: Vec<Program>, execution: ExpressionExecution, reservation: Option<Arc<MemoryReservation>>, page_rows: usize, context: Arc<W>) -> Self {
        Self { source: ListSource::Expressions { cells, execution }, _reservation: reservation, offset: 0, page_rows: page_width(page_rows), context }
    }
}

type Page = (Column, Arc<MemoryReservation>, usize);

fn values_page(values: &[Value], offset: usize, width: usize, memory: &Arc<MemoryBudget>) -> Result<Option<Page>> {
    let end = page_end(offset, width, values.len());
    let slice = values.get(offset..end).unwrap_or_default();
    if slice.is_empty() { return Ok(None); }
    let (column, charge) = pack_evaluated_column(slice, memory)?;
    Ok(Some((column, charge, slice.len())))
}

fn packed_page(
    array: &ArrayRef, field: &Arc<ArrowField>, backing: &Arc<MemoryReservation>,
    offset: &mut usize, width: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    let end = page_end(*offset, width, array.len());
    let Some(len) = step::page_length(*offset, end) else { return Ok(None) };
    let reservation = memory.reserve(512)?;
    let page = batch_from_packed_list(array.slice(*offset, len), Arc::clone(field), reservation, Some(Arc::clone(backing)))?;
    *offset = end;
    Ok(Some(page))
}

async fn expression_page(
    cells: &[Program], execution: &ExpressionExecution, offset: usize, width: usize,
    context: &dyn BatchWork, memory: &Arc<MemoryBudget>,
) -> Result<Option<Page>> {
    let end = page_end(offset, width, cells.len());
    let page = cells.get(offset..end).unwrap_or_default();
    if page.is_empty() { return Ok(None); }
    let scope = AllocationScope::new(memory)?;
    scope.reserve(checked_mul(page.len(), size_of::<Value>())?)?;
    let mut values = Vec::new();
    values.try_reserve_exact(page.len()).map_err(|_| size_error())?;
    for (index, cell) in page.iter().enumerate() {
        context.check_cancelled_at(index)?;
        values.push(execution.evaluate_invocation(&scope, cell, &[]).await?);
    }
    let (column, charge) = pack_evaluated_column(&values, memory)?;
    Ok(Some((column, charge, values.len())))
}

fn integer_page(series: &IntegerSeries, offset: usize, width: usize, context: &dyn BatchWork) -> Result<Option<Page>> {
    let end = page_end(offset, width, series.row_count());
    let Some(len) = step::page_length(offset, end) else { return Ok(None) };
    let (column, charge) = ordinal_column_by(len, "value", context, |index| series.at(offset + index))?;
    Ok(Some((column, charge, len)))
}

fn temporal_page(
    series: &mut TemporalSeries, width: usize, context: &dyn BatchWork, memory: &Arc<MemoryBudget>,
) -> Result<Option<Page>> {
    let scope = AllocationScope::new(memory)?;
    let cap = step::temporal_cap(width);
    scope.reserve(checked_mul(cap, size_of::<Value>())?)?;
    let mut values = Vec::new();
    values.try_reserve_exact(cap).map_err(|_| size_error())?;
    while values.len() < cap {
        context.check_cancelled_at(values.len())?;
        let Some(value) = series.next_value(&scope)? else { break; };
        values.push(value);
    }
    if values.is_empty() { return Ok(None); }
    let (column, charge) = pack_evaluated_column(&values, memory)?;
    Ok(Some((column, charge, values.len())))
}

#[async_trait]
impl<W: BatchWork + Send + 'static> BatchCursor for ListCursor<W> {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        let context = self.context.as_ref();
        let memory = context.memory();
        let (offset, width) = (self.offset, self.page_rows);
        let page = match &mut self.source {
            ListSource::Values(values) => values_page(values, offset, width, memory)?,
            ListSource::Packed { array, field, backing } =>
                return packed_page(array, field, backing, &mut self.offset, width, memory),
            ListSource::Expressions { cells, execution } =>
                expression_page(cells, execution, offset, width, context, memory).await?,
            ListSource::Series(Series::Null) => None,
            ListSource::Series(Series::Integer(series)) => integer_page(series, offset, width, context)?,
            ListSource::Series(Series::Temporal(series)) => temporal_page(series, width, context, memory)?,
        };
        let Some((column, charge, len)) = page else { return Ok(None) };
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
        let skipped = crate::row_slice::complete_rows(remaining, rows, self.page_rows, indexed);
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
            relation_rows: step::initial_rows(scope == OrdinalityScope::Relation),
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
        let (start, end) = crate::row_slice::ordinal_span(step::prior_rows(self.relation_rows), batch.len as u64)
            .ok_or_else(ordinality_overflow)?;
        let (column, reservation) =
            ordinal_column(batch.len, start, &self.name, self.context.as_ref())?;
        batch.append_column(column, reservation, self.context.memory())?;
        self.relation_rows = step::after_page(self.relation_rows, end);
        Ok(Some(batch))
    }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        let skipped = self.input.skip_complete_pages(rows)?;
        if let Some(rows) = &mut self.relation_rows {
            let (_, end) = crate::row_slice::ordinal_span(*rows, skipped).ok_or_else(ordinality_overflow)?;
            *rows = end;
        }
        Ok(skipped)
    }
}
