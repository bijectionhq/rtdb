use std::sync::Arc;

use arrow_array::Array;
use arrow_schema::Field;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{BinaryOp, Expr, Schema};
use rtdb_columnar::{Column, ColumnBatch, owned_projection_bytes, primitive_numeric, stable_read_layout};
use rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, list_value::ListBuilder, logical::LogicalType, value::Value};

use super::{BatchRow, size_error};
use crate::expression_execution::ExpressionExecution;

fn numeric_item(expr: &Expr, schema: &Schema, batch: &ColumnBatch) -> bool {
    stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || match expr {
        Expr::Literal(value) => matches!(value,
            Value::Null | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) |
            Value::F16(_) | Value::F32(_) | Value::F64(_)),
        Expr::Column { id, .. } => schema.position(*id).is_some_and(|position| {
            let admitted = |field, logical: Option<&LogicalType>| logical.is_some_and(|ty|
                primitive_numeric(ty) && stable_read_layout(ty, field))
                && rtdb_value::list_value::ListValue::supports_numeric_arrow(field);
            schema.fields().get(position).is_some_and(|field| primitive_numeric(&field.data_type))
                && batch.columns.get(position).is_some_and(|column| match column {
                    Column::Arrow { field, logical, .. } => admitted(field, logical.as_ref()),
                    Column::Selected(selected) => selected.sources.iter().flatten()
                        .all(|(_, field, logical, _)| admitted(field, logical.as_ref())),
                })
        }),
        Expr::Binary { op: BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply |
            BinaryOp::Divide | BinaryOp::Modulo, left, right } => {
            numeric_item(left, schema, batch) && numeric_item(right, schema, batch)
        }
        _ => false,
    })
}

pub async fn numeric_constructor(
    expr: &Expr, schema: &Schema, batch: &ColumnBatch, execution: &ExpressionExecution,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Expr::List(items) = expr else { return Ok(None); };
    let Some(count) = items.len().checked_mul(batch.len).filter(|&count| i32::try_from(count).is_ok()) else {
        return Ok(None);
    };
    if count == 0 || items.iter().all(|item| matches!(item, Expr::Literal(_)))
        || !items.iter().all(|item| numeric_item(item, schema, batch))
    {
        return Ok(None);
    }
    let bytes = count.checked_mul(64).and_then(|bytes| bytes.checked_add(4096))
        .and_then(|bytes| bytes.checked_add(batch.len.checked_mul(size_of::<i32>())?)).ok_or_else(size_error)?;
    let mut owner = match execution.context.memory().reserve(bytes) {
        Ok(owner) => owner,
        Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => return Ok(None),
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
    let (child, values) = builder.finish().packed_column()
        .ok_or_else(|| Anomaly::from_code(crate::errors::LIST_RESULT, "A numeric list constructor returned a non-numeric item"))?;
    let child = Arc::new(Arc::unwrap_or_clone(child).with_name("$data$"));
    let logical = LogicalType::list(rtdb_columnar::from_field(&child)?);
    let offsets = (0..=batch.len).map(|row| (row * items.len()) as i32).collect::<Vec<_>>();
    let array = rtdb_columnar::build_list_array(child, offsets.into(), &values, None)?;
    let field = Arc::new(Field::new("value", array.data_type().clone(), false));
    let column = Column::Arrow { array, field, logical: Some(logical) };
    let bytes = owned_projection_bytes(&column)?;
    let reservation = crate::sole(&mut owner)?;
    if bytes <= reservation.bytes() { reservation.shrink_to(bytes)?; } else { reservation.grow_to(bytes)?; }
    Ok(Some((column, owner)))
}
