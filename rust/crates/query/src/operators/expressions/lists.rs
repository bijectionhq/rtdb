use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::Field;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{Expr, Schema};
use rtdb_columnar::{Column, ColumnBatch, owned_projection_bytes, primitive_numeric, stable_read_layout};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{list_value::ListBuilder, logical::LogicalType, value::Value}};

use super::{BatchRow, expressions_step as step, size_error};
use super::super::expression_execution::ExpressionExecution;

fn numeric_item(expr: &Expr, schema: &Schema, batch: &ColumnBatch) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match expr {
        Expr::Literal(
            Value::Null | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) |
            Value::F16(_) | Value::F32(_) | Value::F64(_)) => true,
        Expr::Column { id, .. } => schema.position(*id).is_some_and(|position| numeric_column(position, schema, batch)),
        Expr::Binary { op, left, right } if step::list_arithmetic(*op) => {
            numeric_item(left, schema, batch) && numeric_item(right, schema, batch)
        }
        _ => false,
    })
}

fn numeric_column(position: usize, schema: &Schema, batch: &ColumnBatch) -> bool {
    let admitted = |field: &Field, logical: Option<&LogicalType>| step::numeric_source(
        logical.map(|ty| (primitive_numeric(ty), stable_read_layout(ty, field))),
        rtdb_storage_encoding::list_value::ListValue::supports_numeric_arrow(field),
    );
    schema.fields().get(position).is_some_and(|field| primitive_numeric(&field.data_type))
        && batch.columns.get(position).is_some_and(|column| match column {
            Column::Arrow { field, logical, .. } => admitted(field, logical.as_ref()),
            Column::Selected(selected) => selected.source_layouts()
                .all(|(_, field, logical)| admitted(field, logical)),
        })
}

fn numeric_list_end(expr: &Expr, schema: &Schema, batch: &ColumnBatch) -> Option<(i32, usize)> {
    let Expr::List(items) = expr else { return None };
    let end = step::list_offset(batch.len, items.len())?;
    let admitted = step::constructor_step(
        end, || items.iter().all(|item| matches!(item, Expr::Literal(_))),
        || items.iter().all(|item| numeric_item(item, schema, batch)),
    );
    admitted.then_some((end, items.len()))
}

pub async fn numeric_constructor(
    expr: &Expr, schema: &Schema, batch: &ColumnBatch, execution: &ExpressionExecution,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Some((end, width)) = numeric_list_end(expr, schema, batch) else { return Ok(None) };
    let count = end as usize;
    let bytes = step::numeric_list_bytes(count, batch.len).ok_or_else(size_error)?;
    let owner = match execution.context.memory().reserve(bytes) {
        Ok(owner) => owner,
        Err(error) if error.is_memory_exhausted() => return Ok(None),
        Err(error) => return Err(error),
    };
    let metadata = execution.scope()?;
    let invocation = execution.prepare_expression(expr, schema, &metadata)?;
    let scope = execution.scope()?;
    let mut builder = ListBuilder::with_capacity(count);
    for row in 0..batch.len {
        let input = BatchRow { batch, row, admit_dates: false };
        execution.append_numeric_list_items(&scope, &invocation, rtdb_eval::ExpressionRow::Borrowed(&input), &mut builder).await?;
        scope.reset()?;
    }
    finish_numeric_list(builder, owner, batch.len, width, end).map(Some)
}

fn finish_numeric_list(
    builder: ListBuilder, mut owner: Arc<MemoryReservation>, rows: usize, width: usize, end: i32,
) -> Result<(Column, Arc<MemoryReservation>)> {
    let (child, values) = builder.finish().packed_column()
        .ok_or_else(|| Anomaly::from_code(super::super::errors::LIST_RESULT, "A numeric list constructor returned a non-numeric item"))?;
    let child = Arc::new(Arc::unwrap_or_clone(child).with_name("$data$"));
    let logical = LogicalType::list(rtdb_columnar::from_field(&child)?);
    let mut offsets = Vec::with_capacity(rows + 1);
    for row in 0..rows {
        offsets.push(step::list_offset(row, width).ok_or_else(size_error)?);
    }
    offsets.push(end);
    let array = rtdb_columnar::build_list_array(child, offsets.into(), &values, None)?;
    let field = Arc::new(Field::new("value", array.data_type().clone(), false));
    let column = Column::Arrow { array, field, logical: Some(logical) };
    let bytes = owned_projection_bytes(&column)?;
    super::super::sole(&mut owner)?.settle_to(bytes)?;
    Ok((column, owner))
}
