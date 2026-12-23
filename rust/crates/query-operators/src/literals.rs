use std::sync::Arc;

use async_trait::async_trait;
use rtdb_plan::{Expr, PhysicalNode, PhysicalOperator, Schema};
use rtdb_columnar::BatchWork;
use rtdb_value::{logical::LogicalType, error::Result, value::Value};

use crate::{expression_execution::ExpressionExecution, invalid};

use rtdb_columnar::{ColumnBatch, pack_scalar_values, scalar_result_type, size_error};

pub fn supports_literal_rows(rows: &[Vec<Expr>]) -> bool {
    let Some(first) = rows.first() else { return true; };
    rows.iter().all(|row| row.len() == first.len() && row.iter().all(|expression| literal_cell(expression).is_some()))
        && (0..first.len()).all(|position| {
            scalar_result_type(rows.iter().filter_map(|row| row.get(position).and_then(literal_cell))).is_some()
        })
}

pub fn materialize_literal_rows(rows: &[Vec<Expr>], context: &dyn BatchWork) -> Result<Option<ColumnBatch>> {
    let Some(first) = rows.first() else { return Ok(None); };
    let memory = context.memory();
    let mut batch = ColumnBatch::settled(vec![], rows.len(), memory.reserve(256)?)?;
    for position in 0..first.len() {
        context.check_cancelled()?;
        let cells = rows.iter().map(|row| row.get(position).and_then(literal_cell)
            .ok_or_else(|| invalid(crate::errors::COLUMN_LITERAL, "A literal table has a row without a literal cell")));
        let bytes = rows.len().checked_mul(std::mem::size_of::<Value>()).ok_or_else(size_error)?;
        let bytes = cells.clone().try_fold(bytes, |bytes, value| {
            bytes.checked_add(value?.retained_bytes()?).ok_or_else(size_error)
        })?;
        let scratch = memory.reserve(bytes)?;
        let values = cells.map(|value| value.cloned()).collect::<Result<Vec<_>>>()?;
        let ty = scalar_result_type(values.iter()).ok_or_else(|| invalid(crate::errors::COLUMN_LITERAL, "An admitted literal column has mixed types"))?;
        let (column, charge) = pack_scalar_values(&values, ty, memory)?;
        drop((values, scratch));
        batch.append_column(column, charge, memory)?;
    }
    Ok(Some(batch))
}

fn literal_cell(expression: &Expr) -> Option<&Value> {
    match expression { Expr::Literal(value) => Some(value), _ => None }
}

pub async fn materialize_columns(
    rows: &[Vec<Expr>], width: usize, execution: &ExpressionExecution,
) -> Result<Option<rtdb_columnar::ColumnBatch>> {
    use arrow_schema::DataType;
    use rtdb_columnar::{Column, ColumnBatch, FundedArrowCell, pack_evaluated_column};

    if rows.is_empty() { return Ok(None); }
    let memory = execution.context.memory();
    let size = || invalid(crate::errors::TABLE_SIZE, "Table column allocation overflow");
    let _inventory = memory.reserve(width.checked_mul(256).and_then(|size| size.checked_add(4096)).ok_or_else(size)?)?;
    if rows.len() > 1 && width != 0 {
        match materialize_bound_rows(rows, width, execution) {
            Ok(Some(batch)) => return Ok(Some(batch)),
            Ok(None) => {}
            Err(error) if error.is(&rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted)) => {},
            Err(error) => return Err(error),
        }
    }
    let bytes = rows.len().checked_mul(std::mem::size_of::<Value>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size)?;
    let mut columns = (0..width).map(|position| {
        let reservation = memory.reserve(bytes)?;
        let gathered = if rows.len() > 1 { bound_values_nulls(rows, position, execution)? } else { None };
        let values = if gathered.is_none() { Vec::with_capacity(rows.len()) } else { Vec::new() };
        Ok((values, reservation, None, gathered))
    }).collect::<Result<Vec<_>>>()?;
    let input = Schema::default();
    for (index, expressions) in rows.iter().enumerate() {
        execution.context.check_cancelled_at(index)?;
        if expressions.len() != width { return Err(invalid(crate::errors::TABLE_WIDTH, "Table row does not match its declared width")); }
        let scope = execution.scope()?;
        for (expression, (column, reservation, bound, gathered)) in expressions.iter().zip(&mut columns) {
            let invocation = execution.prepare_expression(expression, &input, &scope)?;
            if gathered.is_some() { continue; }
            if rows.len() == 1
                && let Expr::Parameter { index, .. } = expression
                && let Some((source, row)) = execution.parameters.arrow_input(*index)
                && let Some(array) = source.as_record_batch().columns().get(*index)
                && let Some(field) = source.schema().fields().get(*index)
                && let Some(adopted) = source.columns().get(*index)
            {
                if field.metadata().is_empty() && array.data_type() == field.data_type() && array.is_valid(row)
                    && matches!(field.data_type(), DataType::Boolean | DataType::Int8 | DataType::Int16
                        | DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary)
                    && let Ok(logical) = rtdb_columnar::from_field(field)
                    && &logical == invocation.result_type()
                    && let Some(owner) = adopted.sole_adopted_reservation()
                {
                    *bound = Some(FundedArrowCell { array, field, logical: None, owner, row });
                    continue;
                }
            }
            let value = execution.evaluate_invocation(&scope, &invocation, &[]).await?;
            let lease = crate::sole(reservation)?;
            lease.grow_to(lease.bytes().checked_add(value.retained_bytes()?).ok_or_else(size)?)?;
            column.push(value);
        }
    }
    let mut output = ColumnBatch::settled(Vec::new(), rows.len(), memory.reserve(256)?)?;
    for (position, (values, scratch, bound, gathered)) in columns.into_iter().enumerate() {
        if let Some(cell) = bound {
            let reservation = memory.reserve_with_backing(1024, std::iter::once(Arc::clone(cell.owner)))?;
            let field = Arc::new(arrow_schema::Field::new("value", cell.field.data_type().clone(), false));
            let logical = rtdb_columnar::from_field(&field)?;
            let column = Column::Arrow { array: cell.array.slice(cell.row, 1), field, logical: Some(logical) };
            drop((values, scratch));
            output.append_funded_column(column, reservation, memory)?;
            continue;
        }
        let (column, reservation) = match gathered {
            Some(nulls) => pack_bound_values_column(rows, position, nulls, execution)?,
            None => pack_evaluated_column(&values, memory)?,
        };
        drop((values, scratch));
        output.append_column(column, reservation, memory)?;
    }
    Ok(Some(output))
}

fn bound_table_cell<'a>(expression: &Expr, execution: &'a ExpressionExecution) -> Option<(&'a arrow_array::ArrayRef, usize)> {
    use arrow_schema::DataType;

    let Expr::Parameter { index, .. } = expression else { return None; };
    let (source, row) = execution.parameters.arrow_input(*index)?;
    let array = source.as_record_batch().columns().get(*index)?;
    let field = source.schema().fields().get(*index)?;
    (field.data_type() == array.data_type() && field.metadata().is_empty()
        && (array.is_valid(row) || field.is_nullable())
        && matches!(array.data_type(), DataType::Boolean | DataType::Int8 | DataType::Int16
            | DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary)
        && &rtdb_columnar::from_field(field).ok()? == execution.parameters.types().get(*index)?)
        .then_some((array, row))
}

pub fn bound_values_nulls(rows: &[Vec<Expr>], position: usize, execution: &ExpressionExecution) -> Result<Option<usize>> {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;

    let cell = |row: &[Expr]| row.get(position).and_then(|expr| bound_table_cell(expr, execution));
    let Some((first, _)) = rows.first().and_then(|row| cell(row)) else { return Ok(None); };
    let mut remaining = i32::MAX as usize;
    let mut nulls = 0;
    for (index, row) in rows.iter().enumerate() {
        execution.context.check_cancelled_at(index)?;
        let Some((array, row)) = cell(row).filter(|(array, _)| array.data_type() == first.data_type()) else {
            return Ok(None);
        };
        if array.is_null(row) {
            nulls += 1;
            continue;
        }
        let payload = match array.data_type() {
            DataType::Utf8 => array.as_string::<i32>().value_length(row) as usize,
            DataType::Binary => array.as_binary::<i32>().value_length(row) as usize,
            _ => 0,
        };
        let Some(bytes) = remaining.checked_sub(payload) else { return Ok(None); };
        remaining = bytes;
    }
    Ok(Some(nulls))
}

pub fn pack_bound_values_column(
    rows: &[Vec<Expr>], position: usize, nulls: usize, execution: &ExpressionExecution,
) -> Result<(rtdb_columnar::Column, Arc<rtdb_budget::memory::MemoryReservation>)> {
    use arrow_array::cast::AsArray;
    use arrow_schema::{DataType, Field};
    use rtdb_columnar::Column;

    let cell = |row: &Vec<Expr>| row.get(position).and_then(|expression| bound_table_cell(expression, execution));
    let first = rows.first().and_then(cell).filter(|_| rows.iter().all(|row| cell(row).is_some()));
    let Some((first, _)) = first else {
        return Err(invalid(crate::errors::COLUMN_LITERAL, "A bound VALUES column has a cell that is not an Arrow parameter"));
    };
    let data_type = if nulls == rows.len() { DataType::Null } else { first.data_type().clone() };
    let field = Arc::new(Field::new("value", data_type, nulls != 0));
    let logical = rtdb_columnar::from_field(&field)?;
    let memory = execution.context.memory();
    let (array, reservation) = match field.data_type() {
        DataType::Null => {
            let reservation = memory.reserve(256)?;
            (arrow_array::new_null_array(&DataType::Null, rows.len()), reservation)
        }
        DataType::Utf8 => rtdb_columnar::pack_utf8_cells(rows.iter().map(|row| {
            cell(row).and_then(|(array, row)| array.is_valid(row).then(|| array.as_string::<i32>().value(row)))
        }), memory)?,
        _ => {
            let mut bound = 512usize;
            let mut arrays = Vec::with_capacity(rows.len());
            let mut positions = Vec::with_capacity(rows.len());
            for (index, (array, row)) in rows.iter().filter_map(cell).enumerate() {
                execution.context.check_cancelled_at(index)?;
                let cell = rtdb_columnar::estimate_copy_cell_bytes(&field, array.as_ref(), row)?;
                bound = bound.checked_add(cell.checked_mul(4).ok_or_else(rtdb_columnar::size_error)?)
                    .ok_or_else(rtdb_columnar::size_error)?;
                arrays.push(array.as_ref());
                positions.push((index, row));
            }
            let mut reservation = memory.reserve(bound)?;
            let array = rtdb_columnar::copy_selected_cells(&arrays, &positions)?;
            let actual = array.get_array_memory_size();
            let lease = crate::sole(&mut reservation)?;
            if actual > lease.bytes() { lease.grow_to(actual)?; } else { lease.shrink_to(actual)?; }
            (array, reservation)
        }
    };
    execution.context.check_cancelled()?;
    Ok((Column::Arrow { array, field, logical: Some(logical) }, reservation))
}

fn materialize_bound_rows(rows: &[Vec<Expr>], width: usize, execution: &ExpressionExecution) -> Result<Option<rtdb_columnar::ColumnBatch>> {
    use arrow_array::{Array, cast::AsArray};
    use arrow_schema::{DataType, Field};
    use rtdb_columnar::{Column, ColumnBatch};

    let cell = |expression: &Expr| bound_table_cell(expression, execution);
    let Some(leading) = rows.first() else { return Ok(None); };
    for (index, row) in rows.iter().enumerate() {
        execution.context.check_cancelled_at(index)?;
        if row.len() != width || row.iter().zip(leading).any(|(expression, first)| {
            cell(expression).zip(cell(first)).is_none_or(|((array, _), (first, _))| array.data_type() != first.data_type())
        }) {
            return Ok(None);
        }
    }

    let memory = execution.context.memory();
    let size = || invalid(crate::errors::TABLE_SIZE, "Table column allocation overflow");
    let input = Schema::default();
    for (index, row) in rows.iter().enumerate() {
        execution.context.check_cancelled_at(index)?;
        let scope = execution.scope()?;
        for expression in row {
            let invocation = execution.prepare_expression(expression, &input, &scope)?;
            let Expr::Parameter { index, .. } = expression else { return Ok(None); };
            if Some(invocation.result_type()) != execution.parameters.types().get(*index) { return Ok(None); }
        }
    }

    let mut output = ColumnBatch::settled(Vec::new(), rows.len(), memory.reserve(256)?)?;
    for position in 0..width {
        // The loop above admitted each cell, so this skips none.
        let picks = || rows.iter().filter_map(|row| row.get(position).and_then(cell));
        let mut payload = 0usize;
        let mut nulls = 0;
        for (index, (array, row)) in picks().enumerate() {
            execution.context.check_cancelled_at(index)?;
            if array.is_null(row) {
                nulls += 1;
                continue;
            }
            let bytes = match array.data_type() {
                DataType::Utf8 => array.as_string::<i32>().value(row).len(),
                DataType::Binary => array.as_binary::<i32>().value(row).len(),
                _ => 0,
            };
            payload = payload.checked_add(bytes).ok_or_else(size)?;
        }
        if i32::try_from(payload).is_err() { return Ok(None); }
        let bytes = rows.len().checked_mul(256).and_then(|bytes| bytes.checked_add(payload))
            .and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size)?;
        let reservation = memory.reserve(bytes)?;
        let array = if nulls == rows.len() {
            arrow_array::new_null_array(&DataType::Null, rows.len())
        } else {
            let mut arrays = Vec::with_capacity(rows.len());
            let mut positions = Vec::with_capacity(rows.len());
            for (index, (array, row)) in picks().enumerate() {
                execution.context.check_cancelled_at(index)?;
                arrays.push(array.as_ref());
                positions.push((index, row));
            }
            rtdb_columnar::copy_selected_cells(&arrays, &positions)?
        };
        execution.context.check_cancelled()?;
        let field = Arc::new(Field::new("value", array.data_type().clone(), nulls != 0));
        let logical = Some(rtdb_columnar::from_field(&field)?);
        output.append_column(Column::Arrow { array, field, logical }, reservation, memory)?;
    }
    Ok(Some(output))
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
        let PhysicalOperator::ArrowLiteralPages { pages } = self.physical.operator() else { return Err(invalid(crate::errors::PAGE_SOURCE, "Expected Arrow literal pages")); };
        let Some(page) = pages.pages().get(self.next) else { return Ok(None); };
        self.next += 1;
        let batch = page.as_record_batch();
        let bytes = batch.schema_ref().fields().iter().try_fold(256usize, |bytes, field| {
            bytes.checked_add(512).and_then(|bytes| bytes.checked_add(field.size()))
                .ok_or_else(|| invalid(crate::errors::TABLE_SIZE, "Table column allocation overflow"))
        })?;
        let reservation = match page.schema_reservation() {
            Some(schema_res) => self.context.memory().reserve_with_backing(bytes, std::iter::once(Arc::clone(schema_res)))?,
            None => self.context.memory().reserve(bytes)?,
        };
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
        let PhysicalOperator::LiteralPages { pages } = self.physical.operator() else { return Err(invalid(crate::errors::PAGE_SOURCE, "Expected literal pages")); };
        let Some(rows) = pages.get(self.next) else { return Ok(None); };
        self.next += 1;
        let batch = materialize_columns(rows, self.width, &self.execution).await?;
        if batch.is_some() { return Ok(batch); }
        rtdb_columnar::ColumnBatch::empty_with_width(self.width, self.execution.context.memory()).map(Some)
    }
}

#[cfg(test)]
mod tests;
