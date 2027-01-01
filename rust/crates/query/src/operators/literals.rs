use std::sync::Arc;

use arrow_schema::{DataType, Field};
use async_trait::async_trait;
use rtdb_plan::{Expr, PhysicalNode, PhysicalOperator, Schema};
use rtdb_columnar::BatchWork;
use {rtdb_storage_encoding::{logical::LogicalType, value::Value}, rtdb_value::error::Result};

use super::{
    batch_shape::replay_page,
    expression_execution::ExpressionExecution,
    invalid,
};

use rtdb_columnar::{ColumnBatch, pack_scalar_values, scalar_result_type, size_error};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod literals_step;
use literals_step::{ColumnInput, Materialization, MeasureLimit, Packing};
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::FundedArrowCell;

fn supports_literal_rows(rows: &[Vec<Expr>], width: usize) -> bool {
    literals_step::literal_support_step(
        rows.first().map(Vec::len),
        |first| literals_step::row_width(first, width) && rows.iter().all(|row| literals_step::gather_row(row.len(), width, |position| {
            row.get(position).and_then(literal_cell).is_some()
        })),
        |width| (0..width).all(|position| {
            scalar_result_type(rows.iter().filter_map(|row| row.get(position).and_then(literal_cell))).is_some()
        }),
    )
}

fn materialize_literal_rows(rows: &[Vec<Expr>], context: &dyn BatchWork) -> Result<Option<ColumnBatch>> {
    let Some(first) = rows.first() else { return Ok(None); };
    context.check_cancelled()?;
    let memory = context.memory();
    let batch = ColumnBatch::with_column_capacity(rows.len(), first.len(), memory)?;
    if first.is_empty() { return Ok(Some(batch)); }
    let bytes = literals_step::value_bytes(rows.len(), std::mem::size_of::<&Value>()).ok_or_else(size_error)?;
    let _scratch = memory.reserve(bytes)?;
    let values = Vec::<&Value>::with_capacity(rows.len());
    literals_step::gather_columns_step((batch, values), first.len(), |position, (mut batch, mut values)| {
        values.clear();
        for (index, row) in rows.iter().enumerate() {
            context.check_cancelled_at(index)?;
            let value = row.get(position).and_then(literal_cell)
                .ok_or_else(|| invalid(super::errors::COLUMN_LITERAL, "A literal table has a row without a literal cell"))?;
            values.push(value);
        }
        let ty = scalar_result_type(values.iter().copied())
            .ok_or_else(|| invalid(super::errors::COLUMN_LITERAL, "An admitted literal column has mixed types"))?;
        let (column, charge) = pack_scalar_values(&values, ty, memory)?;
        batch.append_funded_column(column, charge, memory)?;
        Ok(Some((batch, values)))
    }).map(|page| page.map(|(batch, _)| batch))
}

fn literal_cell(expression: &Expr) -> Option<&Value> {
    match expression { Expr::Literal(value) => Some(value), _ => None }
}

type PendingColumn<'a> = (Vec<Value>, Arc<MemoryReservation>, ColumnInput<FundedArrowCell<'a>>);

pub async fn materialize_columns(
    rows: &[Vec<Expr>], width: usize, execution: &ExpressionExecution,
) -> Result<Option<rtdb_columnar::ColumnBatch>> {
    if supports_literal_rows(rows, width) {
        return materialize_literal_rows(rows, execution.context.as_ref());
    }
    let Some(_inventory) = literals_step::reserve_table_step(
        rows.len(), width, || invalid(super::errors::TABLE_SIZE, "Table column allocation overflow"),
        |bytes| execution.context.memory().reserve(bytes),
    )? else { return Ok(None); };
    let attempt = literals_step::probe_step(rows.len(), width, || {
        materialize_bound_rows(rows, width, execution).map_err(|error| {
            let exhausted = error.is_memory_exhausted();
            (error, exhausted)
        })
    });
    let mut columns = match literals_step::materialization_step(attempt, || pending_columns(rows, width, execution))? {
        Materialization::Gathered(page) => return Ok(Some(page)),
        Materialization::Pending(columns) => columns,
    };
    fill_columns(rows, execution, &mut columns).await?;
    finish_columns(rows, execution, columns).map(Some)
}

fn pending_columns<'a>(
    rows: &[Vec<Expr>], width: usize, execution: &'a ExpressionExecution,
) -> Result<Vec<PendingColumn<'a>>> {
    let memory = execution.context.memory();
    let size = || invalid(super::errors::TABLE_SIZE, "Table column allocation overflow");
    let bytes = literals_step::scratch_bytes_step(rows.len(), std::mem::size_of::<Value>()).ok_or_else(size)?;
    (0..width).map(|position| {
        let reservation = memory.reserve(bytes)?;
        let gathered = literals_step::probe_step(rows.len(), width, || bound_values_nulls(rows, position, execution))?;
        let (capacity, input) = literals_step::pending_step(rows.len(), gathered);
        Ok((Vec::with_capacity(capacity), reservation, input))
    }).collect()
}

fn borrowed_cell<'a>(
    rows: usize, expression: &Expr, execution: &'a ExpressionExecution, result: &LogicalType,
) -> Option<FundedArrowCell<'a>> {
    let Expr::Parameter { index, .. } = expression else { return None };
    let (source, row) = execution.parameters.arrow_input(*index)?;
    let array = source.as_record_batch().columns().get(*index)?;
    let field = source.schema().fields().get(*index)?;
    let adopted = source.columns().get(*index)?;
    let plain = plain_field(array, field);
    let valid = literals_step::plain_cell_step(plain, || array.is_valid(row))?;
    let same_type = literals_step::cell_type_step(valid, false, || {
        rtdb_columnar::from_field(field).map(|ty| &ty == result)
    });
    let owner = literals_step::singleton(rows, plain, valid, same_type, adopted.sole_adopted_reservation())?;
    Some(FundedArrowCell { array, field, logical: None, owner, row })
}

async fn fill_columns<'a>(
    rows: &[Vec<Expr>], execution: &'a ExpressionExecution, columns: &mut [PendingColumn<'a>],
) -> Result<()> {
    let input = Schema::default();
    for (index, expressions) in rows.iter().enumerate() {
        execution.context.check_cancelled_at(index)?;
        if !literals_step::row_width(expressions.len(), columns.len()) { return Err(invalid(super::errors::TABLE_WIDTH, "Table row does not match its declared width")); }
        let scope = execution.scope()?;
        for (expression, (column, reservation, mode)) in expressions.iter().zip(columns.iter_mut()) {
            let invocation = execution.prepare_expression(expression, &input, &scope)?;
            let evaluate = literals_step::evaluate_step(mode, rows.len(), || {
                borrowed_cell(rows.len(), expression, execution, invocation.result_type())
            });
            if !evaluate { continue; }
            let value = execution.evaluate_invocation(&scope, &invocation, &[]).await?;
            let lease = super::sole(reservation)?;
            lease.extend(value.retained_bytes()?)?;
            column.push(value);
        }
    }
    Ok(())
}

fn finish_columns(
    rows: &[Vec<Expr>], execution: &ExpressionExecution, columns: Vec<PendingColumn<'_>>,
) -> Result<ColumnBatch> {
    use literals_step::FinishedColumn;
    use rtdb_columnar::{Column, pack_evaluated_column};
    let memory = execution.context.memory();
    let mut output = ColumnBatch::with_column_capacity(rows.len(), columns.len(), memory)?;
    for (position, (values, scratch, mode)) in columns.into_iter().enumerate() {
        let finished = literals_step::finish_column_step(
            mode,
            |cell| {
                let reservation = memory.reserve_with_backing(1024, std::iter::once(Arc::clone(cell.owner)))?;
                let field = Arc::new(arrow_schema::Field::new("value", cell.field.data_type().clone(), false));
                let logical = rtdb_columnar::from_field(&field)?;
                let column = Column::Arrow { array: cell.array.slice(cell.row, 1), field, logical: Some(logical) };
                Ok((column, reservation))
            },
            |nulls| pack_bound_values_column(rows, position, nulls, execution),
            || pack_evaluated_column(&values, memory),
        )?;
        drop((values, scratch));
        match finished {
            FinishedColumn::Funded((column, lease)) => output.append_funded_column(column, lease, memory)?,
            FinishedColumn::Packed((column, lease)) => output.append_column(column, lease, memory)?,
        }
    }
    Ok(output)
}

fn plain_field(array: &arrow_array::ArrayRef, field: &Field) -> bool {
    let supported = matches!(field.data_type(), DataType::Boolean | DataType::Int8 | DataType::Int16
        | DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary);
    literals_step::plain_arrow(array.data_type() == field.data_type(), !field.metadata().is_empty(), supported)
}

fn bound_table_cell<'a>(expression: &Expr, execution: &'a ExpressionExecution) -> Option<(&'a arrow_array::ArrayRef, usize)> {
    let Expr::Parameter { index, .. } = expression else { return None; };
    let (source, row) = execution.parameters.arrow_input(*index)?;
    let array = source.as_record_batch().columns().get(*index)?;
    let field = source.schema().fields().get(*index)?;
    let valid = literals_step::plain_cell_step(plain_field(array, field), || array.is_valid(row));
    literals_step::bound_cell_step((array, row), valid, field.is_nullable(), || {
        rtdb_columnar::from_field(field).map(|ty| {
            literals_step::parameter_type_step(execution.parameters.types(), *index, |declared| &ty == declared)
        })
    })
}

fn cell_payload(array: &arrow_array::ArrayRef, row: usize) -> Option<usize> {
    use arrow_array::cast::AsArray;

    literals_step::cell_payload_step(array.is_null(row), || match array.data_type() {
        DataType::Utf8 => Some(array.as_string::<i32>().value_length(row) as usize),
        DataType::Binary => Some(array.as_binary::<i32>().value_length(row) as usize),
        _ => None,
    })
}

pub fn bound_values_nulls(rows: &[Vec<Expr>], position: usize, execution: &ExpressionExecution) -> Result<Option<usize>> {
    let cell = |row: &[Expr]| row.get(position).and_then(|expr| bound_table_cell(expr, execution));
    let Some((first, _)) = rows.first().and_then(|row| cell(row)) else { return Ok(None); };
    let mut used = 0usize;
    let mut nulls = 0;
    for (index, row) in rows.iter().enumerate() {
        execution.context.check_cancelled_at(index)?;
        let candidate = cell(row).map(|(array, row)| ((array, row), array.data_type() == first.data_type()));
        let Some(next) = literals_step::bound_measure_step(used, nulls, candidate, |(array, row)| {
            cell_payload(array, row)
        }) else { return Ok(None); };
        (used, nulls) = next;
    }
    Ok(Some(nulls))
}

pub fn pack_bound_values_column(
    rows: &[Vec<Expr>], position: usize, nulls: usize, execution: &ExpressionExecution,
) -> Result<(rtdb_columnar::Column, Arc<rtdb_budget::memory::MemoryReservation>)> {
    use rtdb_columnar::Column;

    let cell = |row: &Vec<Expr>| row.get(position).and_then(|expression| bound_table_cell(expression, execution));
    let first = rows.first().and_then(cell).map(|(array, _)| {
        let ty = array.data_type();
        (ty, ty == &DataType::Utf8)
    });
    let (packing, data_type) = literals_step::bound_column_step(
        rows.len(), nulls, first, &DataType::Null, || rows.iter().skip(1).all(|row| cell(row).is_some()),
    ).ok_or_else(|| invalid(super::errors::COLUMN_LITERAL, "A bound VALUES column has a cell that is not an Arrow parameter"))?;
    let field = Arc::new(Field::new("value", data_type.clone(), literals_step::nullable(nulls)));
    let logical = rtdb_columnar::from_field(&field)?;
    let (array, reservation) = pack_cells(packing, rows, position, &field, execution)?;
    execution.context.check_cancelled()?;
    Ok((Column::Arrow { array, field, logical: Some(logical) }, reservation))
}

fn pack_cells(
    packing: Packing, rows: &[Vec<Expr>], position: usize, field: &Field, execution: &ExpressionExecution,
) -> Result<(arrow_array::ArrayRef, Arc<MemoryReservation>)> {
    use arrow_array::cast::AsArray;
    let memory = execution.context.memory();
    let cell = |row: &Vec<Expr>| row.get(position).and_then(|expression| bound_table_cell(expression, execution));
    literals_step::pack_step(
        packing,
        |bytes| {
            let reservation = memory.reserve(bytes)?;
            Ok((arrow_array::new_null_array(&DataType::Null, rows.len()), reservation))
        },
        || rtdb_columnar::pack_utf8_cells(rows.iter().map(|row| {
            cell(row).and_then(|(array, row)| array.is_valid(row).then(|| array.as_string::<i32>().value(row)))
        }), memory),
        |mut bound| {
            let mut arrays = Vec::with_capacity(rows.len());
            let mut positions = Vec::with_capacity(rows.len());
            for (index, (array, row)) in rows.iter().filter_map(cell).enumerate() {
                execution.context.check_cancelled_at(index)?;
                let cell = rtdb_columnar::estimate_copy_cell_bytes(field, array.as_ref(), row)?;
                bound = literals_step::copy_bound(bound, cell).ok_or_else(size_error)?;
                arrays.push(array.as_ref());
                positions.push((index, row));
            }
            let mut reservation = memory.reserve(bound)?;
            let array = rtdb_columnar::copy_selected_cells(&arrays, &positions)?;
            let actual = array.get_array_memory_size();
            let lease = super::sole(&mut reservation)?;
            lease.settle_to(actual)?;
            Ok((array, reservation))
        },
    )
}

fn materialize_bound_rows(rows: &[Vec<Expr>], width: usize, execution: &ExpressionExecution) -> Result<Option<rtdb_columnar::ColumnBatch>> {
    let compatible = compatible_rows(rows, width, execution)?;
    if !literals_step::gather_ready_step(compatible, || prepared_rows(rows, execution))? { return Ok(None); }
    let memory = execution.context.memory();
    let output = ColumnBatch::with_column_capacity(rows.len(), width, memory)?;
    literals_step::gather_columns_step(output, width, |position, page| gather_column(rows, position, execution, page))
}

fn compatible_rows(rows: &[Vec<Expr>], width: usize, execution: &ExpressionExecution) -> Result<bool> {
    let cell = |expression: &Expr| bound_table_cell(expression, execution);
    let Some(leading) = rows.first() else { return Ok(false); };
    literals_step::probe_rows_step(rows, |index, row| {
        execution.context.check_cancelled_at(index)?;
        Ok(literals_step::gather_row(row.len(), width, |at| {
            let candidate = row.get(at).and_then(cell).zip(leading.get(at).and_then(cell))
                .map(|((array, row), (first, _))| ((array, row), array.data_type() == first.data_type()));
            literals_step::gather_cell(candidate).is_some()
        }))
    })
}

fn prepared_rows(rows: &[Vec<Expr>], execution: &ExpressionExecution) -> Result<bool> {
    let input = Schema::default();
    literals_step::probe_rows_step(rows, |index, row| {
        execution.context.check_cancelled_at(index)?;
        let scope = execution.scope()?;
        literals_step::probe_rows_step(row, |_, expression| {
            let invocation = execution.prepare_expression(expression, &input, &scope)?;
            let Expr::Parameter { index, .. } = expression else { return Ok(false); };
            Ok(literals_step::parameter_type_step(execution.parameters.types(), *index, |ty| invocation.result_type() == ty))
        })
    })
}

fn gather_measure<'a>(
    cells: impl Iterator<Item = (&'a arrow_array::ArrayRef, usize)>, execution: &ExpressionExecution,
) -> Result<(usize, usize)> {
    let size = || invalid(super::errors::TABLE_SIZE, "Table column allocation overflow");
    let mut payload = 0usize;
    let mut nulls = 0;
    for (index, (array, row)) in cells.enumerate() {
        execution.context.check_cancelled_at(index)?;
        (payload, nulls) = literals_step::measure_cell(
            payload, nulls, cell_payload(array, row), MeasureLimit::Allocation,
        ).ok_or_else(size)?;
    }
    Ok((payload, nulls))
}

fn gather_column(
    rows: &[Vec<Expr>], position: usize, execution: &ExpressionExecution, output: ColumnBatch,
) -> Result<Option<ColumnBatch>> {
    use rtdb_columnar::Column;
    let cell = |expression: &Expr| bound_table_cell(expression, execution);
    let memory = execution.context.memory();
    let size = || invalid(super::errors::TABLE_SIZE, "Table column allocation overflow");
    // compatible_rows admitted each cell, so this skips none.
    let picks = || rows.iter().filter_map(|row| row.get(position).and_then(cell));
    let (payload, nulls) = gather_measure(picks(), execution)?;
    let plan = literals_step::plan_gather(rows.len(), nulls, payload);
    let gathered = literals_step::gather_step(
        plan, size,
        |bytes| {
            let reservation = memory.reserve(bytes)?;
            Ok((arrow_array::new_null_array(&DataType::Null, rows.len()), reservation))
        },
        |bytes| {
            let reservation = memory.reserve(bytes)?;
            let mut arrays = Vec::with_capacity(rows.len());
            let mut positions = Vec::with_capacity(rows.len());
            for (index, (array, row)) in picks().enumerate() {
                execution.context.check_cancelled_at(index)?;
                arrays.push(array.as_ref());
                positions.push((index, row));
            }
            Ok((rtdb_columnar::copy_selected_cells(&arrays, &positions)?, reservation))
        },
    );
    literals_step::append_gathered_step(output, gathered, || execution.context.check_cancelled(), |mut page, (array, reservation)| {
        let field = Arc::new(Field::new("value", array.data_type().clone(), literals_step::nullable(nulls)));
        let logical = Some(rtdb_columnar::from_field(&field)?);
        page.append_column(Column::Arrow { array, field, logical }, reservation, memory)?;
        Ok(page)
    })
}

#[derive(Debug)]
struct FundedPages(Vec<rtdb_columnar::FundedBatch>);

pub fn literal_pages(pages: Vec<rtdb_columnar::FundedBatch>) -> rtdb_plan::LiteralArrowPages {
    rtdb_plan::LiteralArrowPages::new(FundedPages(pages))
}

fn funded_pages(source: &dyn rtdb_plan::LiteralPageSource) -> Option<&FundedPages> {
    (source as &dyn std::any::Any).downcast_ref()
}

impl rtdb_plan::LiteralPageSource for FundedPages {
    fn page_count(&self) -> usize { literals_step::page_count(&self.0) }

    fn rows(&self, page: usize) -> usize {
        let batch = literals_step::page_at(&self.0, page);
        literals_step::page_extent(batch.map(|batch| batch.as_record_batch().num_rows()))
    }

    fn columns(&self, page: usize) -> usize {
        let batch = literals_step::page_at(&self.0, page);
        literals_step::page_extent(batch.map(|batch| batch.as_record_batch().num_columns()))
    }

    fn value(&self, page: usize, row: usize, column: usize) -> Result<Value> {
        let missing = || invalid(super::errors::PAGE_SOURCE, "Missing literal cell");
        let batch = literals_step::page_at(&self.0, page).ok_or_else(missing)?.as_record_batch();
        let (field, array) = literals_step::page_column(batch.schema_ref().fields(), batch.columns(), column)
            .ok_or_else(missing)?;
        rtdb_columnar::read_value(field, array.as_ref(), row)
    }

    fn same_pages(&self, other: &dyn rtdb_plan::LiteralPageSource) -> bool {
        literals_step::same_pages_step(funded_pages(other), |other| {
            self.0.iter().map(|page| page.as_record_batch())
                .eq(other.0.iter().map(|page| page.as_record_batch()))
        })
    }
}

pub struct ArrowLiteralCursor { physical: Arc<PhysicalNode>, next: usize, context: Arc<dyn BatchWork + Send> }

impl ArrowLiteralCursor {
    pub fn new(physical: Arc<PhysicalNode>, context: Arc<dyn BatchWork + Send>) -> Self {
        Self { physical, next: 0, context }
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for ArrowLiteralCursor {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        use rtdb_columnar::{Column, ColumnBatch};
        self.context.check_cancelled()?;
        let PhysicalOperator::ArrowLiteralPages { pages } = self.physical.operator() else { return Err(invalid(super::errors::PAGE_SOURCE, "Expected Arrow literal pages")); };
        let pages = funded_pages(pages.source()).ok_or_else(|| invalid(super::errors::PAGE_SOURCE, "Expected funded literal pages"))?;
        let Some((page, next)) = replay_page(&pages.0, self.next) else { return Ok(None); };
        self.next = next;
        let batch = page.as_record_batch();
        let bytes = batch.schema_ref().fields().iter().try_fold(256usize, |bytes, field| {
            literals_step::field_bytes(bytes, field.size())
                .ok_or_else(|| invalid(super::errors::TABLE_SIZE, "Table column allocation overflow"))
        })?;
        let reservation = literals_step::page_reservation_step(
            bytes, page.schema_reservation(),
            |size, owner| self.context.memory().reserve_with_backing(size, std::iter::once(Arc::clone(owner))),
            |size| self.context.memory().reserve(size),
        )?;
        let columns = batch.columns().iter().zip(batch.schema_ref().fields())
            .map(|(array, field)| Column::borrow_plain_arrow(array, field)).collect();
        Ok(Some(ColumnBatch::sharing(columns, batch.num_rows(), reservation)))
    }
}

pub struct LiteralBatchCursor { physical: Arc<PhysicalNode>, width: usize, next: usize, execution: ExpressionExecution }

impl LiteralBatchCursor {
    pub fn new(physical: Arc<PhysicalNode>, width: usize, execution: ExpressionExecution) -> Self {
        Self { physical, width, next: 0, execution }
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for LiteralBatchCursor {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let PhysicalOperator::LiteralPages { pages } = self.physical.operator() else { return Err(invalid(super::errors::PAGE_SOURCE, "Expected literal pages")); };
        let Some((rows, next)) = replay_page(pages, self.next) else { return Ok(None); };
        self.next = next;
        let batch = materialize_columns(rows, self.width, &self.execution).await;
        literals_step::replay_batch_step(batch, self.width, |width| {
            ColumnBatch::empty_with_width(width, self.execution.context.memory())
        }).map(Some)
    }
}

#[cfg(test)]
mod tests;
