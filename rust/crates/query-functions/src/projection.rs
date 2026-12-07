use crate::ProjectionInputs;
use std::sync::Arc;
use arrow_array::{Array, ArrayRef, FixedSizeListArray, ListArray, StructArray, make_array};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_plan::{CastTarget, Expr, Schema};
use rtdb_value::{logical::LogicalType, error::Result, ordered::StructFields, value::Value};
use rtdb_query_columnar::{Column, ColumnBatch, SelectedColumn, StoredVector};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};

pub fn byte_run_parameter(
    expr: &Expr,
    parameters: &crate::parameters::BoundParameters,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Expr::Parameter { index, data_type } = expr else { return Ok(None); };
    let LogicalType::RunEndEncoded { value, .. } = data_type else { return Ok(None); };
    if !matches!(rtdb_query_columnar::plain_scalar(value), Some(rtdb_value::logical::ScalarType::Utf8 | rtdb_value::logical::ScalarType::Binary)) {
        return Ok(None);
    }
    let Some((source, 0)) = parameters.arrow_input(*index) else { return Ok(None); };
    let batch = source.batch();
    if batch.num_rows() != 1 {
        return Ok(None);
    }
    let field = &batch.schema_ref().fields()[*index];
    let array = batch.column(*index);
    let DataType::RunEndEncoded(_, child) = field.data_type() else { return Ok(None); };
    if !field.metadata().is_empty()
        || !child.metadata().is_empty()
        || !rtdb_columnar::from_field(field).is_ok_and(|observed| observed == *data_type)
        || (rtdb_columnar::ArrowCell { field, array: array.as_ref(), row: 0 }).is_null()?
    {
        return Ok(None);
    }
    let bytes = field.size().checked_add(data_type.retained_bytes()?)
        .and_then(|bytes| bytes.checked_add(128)).ok_or_else(rtdb_query_columnar::size_error)?;
    let owner = match memory.reserve_with_backing(bytes, std::iter::once(Arc::clone(source.reservation()))) {
        Ok(owner) => owner,
        Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => return Ok(None),
        Err(error) => return Err(error),
    };
    let column = Column::Arrow {
        array: Arc::clone(array), field: Arc::clone(field), logical: Some(data_type.clone()),
    };
    Ok(Some((column, owner)))
}

/// A bare column or parameter of a projection over one bound row, shared rather than computed.
pub fn bound_column(expr: &Expr, schema: &Schema, columns: &[Column], parameters: &[Column]) -> Option<Column> {
    match expr {
        Expr::Column { id, .. } => schema.position(*id).map(|position| columns[position].duplicate()),
        Expr::Parameter { index, .. } => parameters.get(*index).map(Column::duplicate),
        _ => None,
    }
}

/// Whether an expression has a shape the kernel may compute; its cells' types decide per batch.
pub fn shaped(expr: &Expr) -> bool {
    match expr {
        Expr::Column { .. } | Expr::Parameter { .. } | Expr::RowCopy(_) => true,
        Expr::Literal(value) => literal(value),
        calendar if crate::calendar::shaped(calendar) => true,
        // Sums and products the native evaluator computes where their operands' layouts allow.
        Expr::Binary { op: rtdb_plan::BinaryOp::Add | rtdb_plan::BinaryOp::Subtract | rtdb_plan::BinaryOp::Multiply, left, right } => shaped(left) && shaped(right),
        Expr::Struct(fields) => fields.iter().all(|(_, field)| shaped(field)),
        Expr::Field { expr, .. } => matches!(expr.as_ref(), Expr::Column { .. }),
        Expr::Coalesce(args) => args.iter().all(shaped),
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Coalesce) => args.iter().all(shaped),
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Patch) => args.iter().all(|arg| matches!(arg, Expr::Column { .. })),
        Expr::Call { name, args, .. } if clock(name, args) => true,
        call if super::search::shaped(call) => true,
        Expr::Cast { expr: inner, target: CastTarget::Fixed(_) } if shaped(inner) => true,
        expr => crate::lowerable(expr),
    }
}
fn literal(value: &Value) -> bool {
    matches!(value, Value::Null | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_) | Value::F64(_) | Value::Utf8(_) | Value::Bool(_) | Value::Timestamp { .. })
}
/// The query clock, which `BatchExpressions` reads once and hands the kernels as a literal.
pub fn clock(name: &rtdb_plan::FunctionId, args: &[Expr]) -> bool { args.is_empty() && name.is(rtdb_plan::BuiltinFunction::CurrentTimestamp) }
/// Whether `expr` contains a query-clock read that `BatchExpressions` substitutes once per execution.
pub fn has_clock(expr: &Expr) -> bool {
    let mut found = false;
    expr.visit(&mut |expr| if let Expr::Call { name, args, .. } = expr && clock(name, args) { found = true; });
    found
}

pub fn shared_column(expr: &Expr, schema: &Schema, batch: &ColumnBatch, memory: &Arc<MemoryBudget>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    match expr {
        Expr::Column { id, .. } => {
            let Some(position) = schema.position(*id) else { return Ok(None); };
            let (mut column, owner) = batch.columns[position].duplicate_for_projection(batch.column_reservation(position), memory)?;
            if let Column::Values(values) = &mut column {
                for value in values { value.admit_expression_dates()?; }
            }
            Ok(Some((column, owner)))
        }
        Expr::Field { .. } => match shared_field_path(expr, schema, batch, memory) {
            Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => Ok(None),
            Ok(Some((column, owner))) if selected_decimal_cells_valid(&column) => Ok(Some((column, owner))),
            Ok(_) => Ok(None),
            result => result,
        },
        Expr::Struct(fields) if direct_struct(fields, schema, batch) => {
            let inputs = fields.iter().map(|(name, expr)| {
                let Expr::Column { id, .. } = expr else { unreachable!("The struct's inputs are columns"); };
                (name.as_str(), schema.position(*id).expect("The struct's input field was checked"))
            });
            shared_record(inputs, batch, memory)
        }
        Expr::RowCopy(fields) if row_copy_compatible(fields, schema, batch) => {
            let inputs = fields.iter().map(|field| (field.name.as_str(), schema.position(field.id).expect("Row-copy field is in the input")));
            shared_record(inputs, batch, memory)
        }
        Expr::Cast { expr, target: CastTarget::Fixed(target) } if rtdb_query_columnar::plain_scalar(target).is_some_and(rtdb_query_columnar::copyable) => {
            let Some((column, owner)) = shared_column(expr, schema, batch, memory)? else { return Ok(None); };
            Ok(identity_cast(&column, target).then_some((column, owner)))
        }
        _ => Ok(None),
    }
}

fn shared_record<'a>(inputs: impl ExactSizeIterator<Item = (&'a str, usize)> + Clone, batch: &ColumnBatch, memory: &Arc<MemoryBudget>)
    -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    assemble_record(inputs.len(), inputs.map(|(name, position)| {
        (name, &batch.columns[position], batch.column_reservation(position))
    }), memory)
}

fn assemble_record<'a>(
    width: usize,
    inputs: impl ExactSizeIterator<Item = (&'a str, &'a Column, &'a Arc<MemoryReservation>)> + Clone,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let bytes = inputs.clone().try_fold(512usize, |bytes, (name, column, _)| {
        let Column::Arrow { field, logical: Some(logical), .. } = column else { unreachable!("The struct's inputs were checked"); };
        let logical = logical.retained_bytes()?;
        field.size().checked_add(logical).and_then(|child| child.checked_add(name.len()))
            .and_then(|child| child.checked_mul(2)).and_then(|child| child.checked_add(512))
            .and_then(|child| bytes.checked_add(child)).ok_or_else(rtdb_query_columnar::size_error)
    })?;
    let owner = memory.reserve_with_backing(bytes, inputs.clone().map(|(_, _, owner)| Arc::clone(owner)))?;
    Ok(record_from_columns(width, inputs.map(|(name, column, _)| (name, column))).map(|column| (column, owner)))
}

pub fn computed_record(
    expr: &Expr, schema: &Schema, batch: &ColumnBatch, parameters: rtdb_expr::Parameters<'_>, context: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    match try_record(expr, schema, batch, parameters, context) {
        Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => Ok(None),
        result => result,
    }
}

fn try_record(
    expr: &Expr, schema: &Schema, batch: &ColumnBatch, parameters: rtdb_expr::Parameters<'_>, context: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    if batch.len == 0 { return Ok(None); }
    let memory = context.work.memory();
    let (fields, row_copy) = match expr {
        Expr::Struct(fields) if !fields.is_empty() => (fields.len(), false),
        Expr::RowCopy(fields) if !fields.is_empty() => (fields.len(), true),
        Expr::Field { expr: parent, name, .. } if matches!(parent.as_ref(), Expr::Struct(_) | Expr::Field { .. }) => {
            let Some((parent, owner)) = try_record(parent, schema, batch, parameters, context)? else { return Ok(None); };
            let result = shared_field(&parent, name, &owner, memory)?;
            return Ok(result.filter(|(column, _)| validate_kernel_projection(expr, column).is_ok()));
        }
        _ => return Ok(None),
    };
    let bytes = fields.checked_mul(size_of::<(&str, Column, Arc<MemoryReservation>)>()).ok_or_else(rtdb_query_columnar::size_error)?;
    let _inputs = memory.reserve(bytes)?;
    let mut inputs: Vec<(&str, Column, Arc<MemoryReservation>)> = Vec::with_capacity(fields);
    let mut add = |name, column: Column, owner| {
        let Column::Arrow { field, logical: Some(logical), .. } = &column else { return false; };
        if !record_field(field, true) || !rtdb_query_columnar::stable_read_layout(logical, field) { return false; }
        if let Some(input) = inputs.iter_mut().find(|input| input.0 == name) {
            *input = (name, column, owner);
        } else {
            inputs.push((name, column, owner));
        }
        true
    };
    match expr {
        Expr::Struct(fields) => for (name, expr) in fields {
            let funded = if let Expr::Call { name, args, .. } = expr
                && matches!(name.builtin(), Some(rtdb_plan::BuiltinFunction::Upper | rtdb_plan::BuiltinFunction::Lower)) && matches!(args.as_slice(), [Expr::Column { .. }])
            {
                let input = crate::funded_record_case(expr, schema, batch, parameters, memory);
                context.work.check_cancelled()?;
                input.ok().flatten()
            } else if let Expr::Call { name, args, .. } = expr
                && name.is(rtdb_plan::BuiltinFunction::Reverse) && let [source] = args.as_slice()
            {
                super::text::record_reverse(source, schema, batch, parameters, context.work)?
            } else {
                None
            };
            let input = match funded {
                Some(input) => Some(input),
                None => record_input(expr, schema, batch, parameters, context)?,
            };
            let Some((column, owner)) = input else { return Ok(None); };
            if !add(name.as_str(), column, owner) { return Ok(None); }
        },
        Expr::RowCopy(fields) => for field in fields {
            let Some(position) = schema.position(field.id) else { return Ok(None); };
            let Some((column, owner)) = record_vector(&batch.columns[position], batch.column_reservation(position), batch.len, memory)? else { return Ok(None); };
            if !add(field.name.as_str(), column, owner) { return Ok(None); }
        },
        _ => unreachable!("The projection is a record"),
    }
    let result = assemble_record(inputs.len(), inputs.iter().map(|(name, column, owner)| (*name, column, owner)), memory)?;
    if !row_copy && let Some((column, _)) = &result && validate_kernel_projection(expr, column).is_err() {
        return Ok(None);
    }
    Ok(result)
}

fn record_input(
    expr: &Expr, schema: &Schema, batch: &ColumnBatch, parameters: rtdb_expr::Parameters<'_>, context: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let memory = context.work.memory();
    match expr {
        Expr::Column { id, .. } => {
            let Some(position) = schema.position(*id) else { return Ok(None); };
            record_vector(&batch.columns[position], batch.column_reservation(position), batch.len, memory)
        }
        Expr::Field { .. } => {
            let Some((column, owner)) = shared_column(expr, schema, batch, memory)? else {
                return try_record(expr, schema, batch, parameters, context);
            };
            match column {
                Column::Arrow { .. } => Ok(Some((column, owner))),
                _ => record_vector(&column, &owner, batch.len, memory),
            }
        }
        Expr::Struct(_) => try_record(expr, schema, batch, parameters, context),
        Expr::Cast { expr: inner, target: CastTarget::Fixed(target) } => {
            let leaf = matches!(inner.as_ref(), Expr::Column { .. } | Expr::Field { .. } | Expr::Literal(_));
            if (leaf || same_scalar(&inner.data_type(), target))
                && let Some((column, owner)) = record_input(inner, schema, batch, parameters, context)?
                && identity_cast(&column, target)
            {
                return Ok(Some((column, owner)));
            }
            kernel_record_input(expr, schema, batch, parameters, context)
        }
        Expr::List(_) | Expr::Literal(_) => {
            let Some(bytes) = bound(expr, schema, batch)? else { return Ok(None); };
            let owner = memory.reserve(bytes)?;
            let Some(column) = column(expr, schema, batch, parameters).ok().flatten() else { return Ok(None); };
            match column {
                Column::Arrow { .. } => Ok(Some((column, owner))),
                _ => record_vector(&column, &owner, batch.len, memory),
            }
        }
        Expr::Binary { op: rtdb_plan::BinaryOp::Concat, .. } => match super::concat::concat_column(expr, schema, batch, context.work) {
            Ok(column) => Ok(column),
            Err(_) => { context.work.check_cancelled()?; Ok(None) }
        },
        Expr::Cast { target: CastTarget::Temporal(_), .. } | Expr::Binary { .. } | Expr::Unary { .. }
        | Expr::Like { .. } | Expr::Between { .. } | Expr::Case { .. } | Expr::SimpleCase { .. } =>
            kernel_record_input(expr, schema, batch, parameters, context),
        Expr::Coalesce(_) | Expr::Call { .. } => {
            let Some((column, owner)) = coalesce_selection(expr, schema, batch, memory)? else {
                return kernel_record_input(expr, schema, batch, parameters, context);
            };
            record_vector(&column, &owner, batch.len, memory)
        }
        _ => Ok(None),
    }
}

fn kernel_record_input(
    expr: &Expr, schema: &Schema, batch: &ColumnBatch, parameters: rtdb_expr::Parameters<'_>, context: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let memory = context.work.memory();
    let Some(kernel) = crate::Projection::bind(expr, schema) else { return Ok(None); };
    // A failed speculative kernel leaves the row evaluator to raise the first reached error across fields.
    let Some(column) = kernel.column_in(batch, parameters, context.session, context.instant, memory).ok().flatten() else { return Ok(None); };
    let owner = memory.reserve(rtdb_query_columnar::owned_projection_bytes(&column)?)?;
    Ok(Some((column, owner)))
}

fn record_vector(
    column: &Column, owner: &Arc<MemoryReservation>, len: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    match column {
        Column::Arrow { field, logical: Some(logical), .. } if record_field(field, true) && rtdb_query_columnar::stable_read_layout(logical, field) =>
            column.duplicate_for_projection(owner, memory).map(Some),
        Column::Selected(selected) => {
            if let Some(((array, field, Some(logical), custody), rows)) = selected.contiguous_source(0..len)
                && rows.len() == array.len() && record_field(field, true) && rtdb_query_columnar::stable_read_layout(logical, field)
            {
                let owner = memory.reserve_with_backing(logical.retained_bytes()?, std::iter::once(Arc::clone(custody.as_ref().unwrap_or(owner))))?;
                return Ok(Some((Column::Arrow { array: Arc::clone(array), field: Arc::clone(field), logical: Some(logical.clone()) }, owner)));
            }
            if selected.source_layouts().any(|(_, field, logical)| {
                !logical.is_some_and(|logical| record_field(field, true) && rtdb_query_columnar::stable_read_layout(logical, field))
            }) { return Ok(None); }
            if let Some(((array, field, logical), owner)) = selected.uniform_fragment_vector(0..len, memory).ok().flatten() {
                return Ok(Some((Column::Arrow { array, field, logical }, owner)));
            }
            let mut layouts = selected.source_layouts().filter_map(|(_, field, logical)| {
                (field.data_type() != &DataType::Null).then_some((field, logical?))
            });
            let Some((field, logical)) = layouts.next() else { return Ok(None); };
            let nullable = logical.clone().maybe();
            if !layouts.all(|(other, ty)| other.data_type() == field.data_type() && other.metadata() == field.metadata()
                && ty.clone().maybe() == nullable)
            {
                return Ok(None);
            }
            let field = Arc::new(field.clone().with_nullable(true));
            Ok(selected.relayout(&nullable, &field, memory, false, false)?.map(|(array, owner)| {
                (Column::Arrow { array, field, logical: Some(nullable) }, owner)
            }))
        }
        _ => Ok(None),
    }
}

pub(super) fn record_field(field: &ArrowField, decimals: bool) -> bool {
    match field.data_type() {
        DataType::Null => field.is_nullable(),
        DataType::Struct(fields) => fields.iter().all(|field| record_field(field, decimals)),
        DataType::List(child) | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => record_field(child, decimals),
        DataType::Union(fields, _) => fields.iter().all(|(_, field)| record_field(field, decimals)),
        DataType::RunEndEncoded(..) => false,
        ty => decimals || rtdb_value::decimal_arrow::decimal_parameters(ty).is_none(),
    }
}

fn selected_decimal_cells_valid(column: &Column) -> bool {
    let Column::Selected(selected) = column else { return true; };
    let mut decimal = false;
    for (_, field, _) in selected.source_layouts() {
        if rtdb_value::decimal_arrow::decimal_parameters(field.data_type()).is_some() {
            decimal = true;
        } else if !record_field(field, false) {
            return false;
        }
    }
    if !decimal { return true; }
    (0..selected.cells.len()).all(|row| match column.arrow_cell(row) {
        Some(Some((array, field, _, row))) => rtdb_columnar::ArrowCell { array, field, row }.validate_decimal_precision().is_ok(),
        Some(None) => true,
        None => false,
    })
}

fn shared_field_path(
    expression: &Expr, schema: &Schema, batch: &ColumnBatch, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Expr::Field { expr, name, .. } = expression else { return Ok(None); };
    if let Expr::Column { id, .. } = expr.as_ref() {
        let Some(position) = schema.position(*id) else { return Ok(None); };
        return shared_field(&batch.columns[position], name, batch.column_reservation(position), memory);
    }
    let Some((parent, owner)) = shared_field_path(expr, schema, batch, memory)? else { return Ok(None); };
    shared_field(&parent, name, &owner, memory)
}

fn shared_field(
    column: &Column, name: &str, owner: &Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    match column {
        Column::Arrow { array, field, logical: Some(logical) } => {
            let Some((parent, child, field, logical)) = struct_child(array, field, logical, name) else { return Ok(None); };
            funded_child(parent, child, field, logical, owner, memory)
        }
        Column::Selected(selected) => {
            let bytes = selected.sources.len().checked_mul(size_of::<Option<StoredVector>>() + 1)
                .and_then(|bytes| bytes.checked_add(512)).ok_or_else(rtdb_query_columnar::size_error)?;
            let selection_owner = memory.reserve_with_backing(bytes, std::iter::once(Arc::clone(owner)))?;
            let mut used = vec![false; selected.sources.len()];
            for (source, _) in selected.cells.iter() { used[source] = true; }
            let mut sources = Vec::with_capacity(selected.sources.len());
            for (source, used) in selected.sources.iter().zip(used) {
                let Some((array, field, logical, custody)) = source.as_ref().filter(|_| used) else {
                    sources.push(None);
                    continue;
                };
                let Some(logical) = logical else { return Ok(None); };
                if *logical == LogicalType::Null && field.data_type() == &DataType::Null && field.is_nullable() {
                    sources.push(None);
                    continue;
                }
                let Some((parent, child, field, logical)) = struct_child(array, field, logical, name) else {
                    if absent_in_plain_record(array, field, logical, name) {
                        sources.push(None);
                        continue;
                    }
                    return Ok(None);
                };
                if !record_field(field, true) { return Ok(None); }
                let Some((Column::Arrow { array, field, logical }, charge)) =
                    funded_child(parent, child, field, logical, custody.as_ref().unwrap_or(owner), memory)? else { return Ok(None); };
                sources.push(Some((array, field, logical, Some(charge))));
            }
            let column = Column::Selected(SelectedColumn { sources: Arc::new(sources), cells: selected.cells.clone() });
            Ok(Some((column, selection_owner)))
        }
        _ => Ok(None),
    }
}

fn absent_in_plain_record(array: &ArrayRef, field: &ArrowField, logical: &LogicalType, name: &str) -> bool {
    let DataType::Struct(children) = field.data_type() else { return false; };
    array.data_type() == field.data_type() && field.metadata().is_empty() && rtdb_query_columnar::stable_read_layout(logical, field)
        && children.iter().all(|child| {
            child.name() != name && child.metadata().is_empty() && match child.data_type() {
                DataType::Null => child.is_nullable(),
                DataType::Boolean | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                | DataType::Float32 | DataType::Float64 | DataType::Utf8 | DataType::Binary => true,
                _ => false,
            }
        })
}

fn funded_child(
    parent: &StructArray, child: &ArrayRef, field: &Arc<ArrowField>, logical: &LogicalType,
    source: &Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let wrap = parent.null_count() != 0 && child.data_type() != &DataType::Null;
    if wrap && matches!(child.data_type(), DataType::Union(..) | DataType::RunEndEncoded(..)) { return Ok(None); }
    let logical_bytes = logical.retained_bytes()?;
    let owner = if wrap {
        let bitmap = if child.nulls().is_some() { child.len().div_ceil(8) } else { 0 };
        let descriptor = child.get_array_memory_size().checked_sub(child.get_buffer_memory_size()).ok_or_else(rtdb_query_columnar::size_error)?;
        let bytes = logical_bytes.checked_add(field.size()).and_then(|bytes| bytes.checked_add(descriptor))
            .and_then(|bytes| bytes.checked_mul(4)).and_then(|bytes| bytes.checked_add(bitmap))
            .and_then(|bytes| bytes.checked_add(512)).ok_or_else(rtdb_query_columnar::size_error)?;
        memory.reserve_with_backing(bytes, std::iter::once(Arc::clone(source)))?
    } else {
        let copied = logical_bytes.checked_sub(size_of::<LogicalType>()).ok_or_else(rtdb_query_columnar::size_error)?;
        if copied == 0 { Arc::clone(source) }
        else { memory.reserve_with_backing(copied, std::iter::once(Arc::clone(source)))? }
    };
    Ok(project_struct_child(parent, child, field, logical).map(|column| (column, owner)))
}

/// Bounds what `column` allocates for `expr`, or `None` where it would not compute it.
pub fn bound(expr: &Expr, schema: &Schema, batch: &ColumnBatch) -> Result<Option<usize>> {
    let rows = batch.len;
    let per_row = |bytes: usize| rows.checked_mul(bytes).and_then(|total| total.checked_add(256)).ok_or_else(rtdb_query_columnar::size_error);
    Ok(Some(match expr {
        Expr::Column { id, .. } => match schema.position(*id) { Some(position) => batch.columns[position].retained_bytes()?, None => return Ok(None) },
        Expr::Literal(value) if literal(value) => rtdb_query_columnar::repeated_cell_bound(value, rows)?,
        Expr::Parameter { .. } => 0,
        Expr::List(items) => {
            let Some((arrays, logical)) = list_columns(items, schema, batch) else { return Ok(None); };
            let bytes = arrays.iter().try_fold(4096usize, |bytes, array| {
                let visible = array.to_data().get_slice_memory_size().unwrap_or_else(|_| array.get_buffer_memory_size());
                visible.checked_mul(4).and_then(|size| bytes.checked_add(size)).ok_or_else(rtdb_query_columnar::size_error)
            })?;
            let metadata = logical.retained_bytes()?;
            items.len().checked_mul(64).and_then(|bytes| bytes.checked_add(8))
                .and_then(|bytes| bytes.checked_mul(rows))
                .and_then(|scratch| scratch.checked_add(bytes))
                .and_then(|bytes| bytes.checked_add(metadata.checked_mul(8)?))
                .ok_or_else(rtdb_query_columnar::size_error)?
        }
        Expr::Field { expr, name, .. } => {
            let Some((_, _, array, field, logical)) = struct_field(expr, name, schema, batch) else { return Ok(None); };
            per_row(1)?.checked_add(array.get_array_memory_size())
                .and_then(|bytes| bytes.checked_add(field.size().checked_mul(4)?))
                .and_then(|bytes| bytes.checked_add(logical.retained_bytes().ok()?))
                .ok_or_else(rtdb_query_columnar::size_error)?
        }
        Expr::Struct(fields) => {
            if direct_struct(fields, schema, batch) {
                return fields.iter().try_fold(4096usize, |bytes, (name, expression)| {
                    let Some(child) = bound(expression, schema, batch)? else { return Err(rtdb_query_columnar::size_error()); };
                    bytes.checked_add(child).and_then(|bytes| bytes.checked_add(name.len().checked_mul(8)?))
                        .ok_or_else(rtdb_query_columnar::size_error)
                }).map(Some);
            }
            let mut total = per_row(std::mem::size_of::<Value>().checked_add(256).ok_or_else(rtdb_query_columnar::size_error)?)?;
            for (name, field) in fields {
                let Some(child) = bound(field, schema, batch)? else { return Ok(None) };
                let cells = match field {
                    Expr::Column { id, .. } => match schema.position(*id) { Some(position) => (0..rows).try_fold(0usize, |sum, row| sum.checked_add(batch.columns[position].bound(row)?).ok_or_else(rtdb_query_columnar::size_error))?, None => return Ok(None) },
                    _ => child,
                };
                total = per_row(name.len().checked_add(std::mem::size_of::<Value>() + std::mem::size_of::<String>() + 64).ok_or_else(rtdb_query_columnar::size_error)?)?
                    .checked_add(child).and_then(|bytes| bytes.checked_add(cells)).and_then(|bytes| bytes.checked_add(total)).ok_or_else(rtdb_query_columnar::size_error)?;
            }
            total
        }
        Expr::Coalesce(args) => return coalesce_bound(args, schema, batch),
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Coalesce) => return coalesce_bound(args, schema, batch),
        Expr::Cast { expr: inner, target: CastTarget::Fixed(_) } => return bound(inner, schema, batch),
        Expr::RowCopy(fields) => {
            if row_copy_compatible(fields, schema, batch) {
                let bytes = fields.iter().try_fold(4096usize, |bytes, field| {
                    let position = schema.position(field.id).expect("Row-copy field is in the input");
                    let retained = batch.columns[position].retained_bytes()?;
                    let metadata = field.data_type.retained_bytes()?.checked_add(field.name.len())
                        .and_then(|bytes| bytes.checked_mul(8)).ok_or_else(rtdb_query_columnar::size_error)?;
                    bytes.checked_add(retained).and_then(|bytes| bytes.checked_add(metadata)).ok_or_else(rtdb_query_columnar::size_error)
                })?;
                return Ok(Some(bytes));
            }
            let mut total = per_row(std::mem::size_of::<Value>().checked_add(256).ok_or_else(rtdb_query_columnar::size_error)?)?;
            for field in fields {
                let Some(position) = schema.position(field.id) else { return Ok(None) };
                let cells = (0..rows).try_fold(0usize, |sum, row| sum.checked_add(batch.columns[position].bound(row)?).ok_or_else(rtdb_query_columnar::size_error))?;
                total = per_row(field.name.len().checked_add(std::mem::size_of::<Value>() + std::mem::size_of::<String>() + 64).ok_or_else(rtdb_query_columnar::size_error)?)?
                    .checked_add(cells).and_then(|bytes| bytes.checked_add(total)).ok_or_else(rtdb_query_columnar::size_error)?;
            }
            total
        }
        _ => return Ok(None),
    }))
}
/// The computed arguments, and one cell of each per row.
fn coalesce_bound(args: &[Expr], schema: &Schema, batch: &ColumnBatch) -> Result<Option<usize>> {
    let rows = batch.len;
    let mut total = rows.checked_mul(std::mem::size_of::<Value>() + 64).and_then(|bytes| bytes.checked_add(256)).ok_or_else(rtdb_query_columnar::size_error)?;
    for arg in args {
        let Some(computed) = bound(arg, schema, batch)? else { return Ok(None) };
        let cells = match arg {
            Expr::Column { id, .. } => match schema.position(*id) { Some(position) => (0..rows).try_fold(0usize, |sum, row| sum.checked_add(batch.columns[position].bound(row)?).ok_or_else(rtdb_query_columnar::size_error))?, None => return Ok(None) },
            _ => computed,
        };
        total = total.checked_add(computed).and_then(|bytes| bytes.checked_add(cells)).ok_or_else(rtdb_query_columnar::size_error)?;
    }
    Ok(Some(total))
}
pub fn column(expr: &Expr, schema: &Schema, batch: &ColumnBatch, parameters: rtdb_expr::Parameters<'_>) -> Result<Option<Column>> {
    match expr {
        Expr::Column { id, .. } => {
            let Some(position) = schema.position(*id) else { return Ok(None) };
            Ok(Some(match &batch.columns[position] {
                column @ (Column::Arrow { .. } | Column::Selected(_)) => column.duplicate(),
                Column::Values(values) => Column::Values(values.iter().map(|value| { let mut value = value.clone(); value.admit_expression_dates()?; Ok(value) }).collect::<Result<_>>()?),
            }))
        }
        Expr::Literal(value) if literal(value) => rtdb_query_columnar::repeat_cell(value, batch.len).map(Some),
        Expr::List(items) => {
            let Some((arrays, logical)) = list_columns(items, schema, batch) else { return Ok(None); };
            let child = Arc::new(rtdb_columnar::to_field("item", &logical)?);
            let picked = (0..batch.len).flat_map(|row| (0..arrays.len()).map(move |column| (column, row))).collect::<Vec<_>>();
            let Ok(values) = rtdb_columnar::copy_selected_cells(&arrays, &picked) else { return Ok(None); };
            let offsets = OffsetBuffer::from_lengths(std::iter::repeat_n(arrays.len(), batch.len));
            let array = Arc::new(ListArray::try_new(child, offsets, values, None).map_err(|error| crate::invalid("column-list", error))?);
            let field = Arc::new(ArrowField::new("value", array.data_type().clone(), false));
            Ok(Some(Column::Arrow { array, field, logical: Some(LogicalType::list(logical)) }))
        }
        Expr::Field { expr, name, .. } => {
            let Some((_, parent, child, field, logical)) = struct_field(expr, name, schema, batch) else { return Ok(None); };
            Ok(project_struct_child(parent, child, field, logical))
        }
        Expr::Struct(fields) => {
            if direct_struct(fields, schema, batch) {
                let columns = fields.iter().map(|(name, expr)| {
                    let Expr::Column { id, .. } = expr else { unreachable!("The struct's inputs are columns"); };
                    let position = schema.position(*id).expect("The struct's input field was checked");
                    (name.as_str(), &batch.columns[position])
                });
                return Ok(record_from_columns(fields.len(), columns));
            }
            let mut columns = Vec::with_capacity(fields.len());
            for (_, field) in fields {
                let Some(column) = column(field, schema, batch, parameters)? else { return Ok(None) };
                columns.push(column);
            }
            let mut values = Vec::with_capacity(batch.len);
            for row in 0..batch.len {
                let mut document = StructFields::new();
                for ((name, _), column) in fields.iter().zip(&columns) {
                    let mut value = column.value(row)?;
                    value.admit_box_date()?;
                    document.insert(name.clone(), value);
                }
                let mut value = Value::Struct(document);
                value.admit_expression_dates()?;
                rtdb_expr::validate_projection_value(&value)?;
                values.push(value);
            }
            Ok(Some(Column::Values(values)))
        }
        Expr::Coalesce(args) => coalesce(args, schema, batch, parameters),
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Coalesce) => coalesce(args, schema, batch, parameters),
        Expr::Cast { expr: inner, target: CastTarget::Fixed(target) } => {
            let Some(column) = column(inner, schema, batch, parameters)? else { return Ok(None) };
            Ok(identity_cast(&column, target).then_some(column))
        }
        Expr::RowCopy(fields) => row_copy(fields, schema, batch),
        _ => Ok(None),
    }
}

fn same_scalar(declared: &LogicalType, target: &LogicalType) -> bool {
    let strip = |ty: &LogicalType| match ty.unencoded() { LogicalType::Maybe(inner) => *inner, ty => ty };
    strip(declared) == strip(target)
}

fn identity_cast(column: &Column, target: &LogicalType) -> bool {
    let Column::Arrow { logical: Some(logical), .. } = column else { return false; };
    let target = target.unencoded();
    let target = match &target { LogicalType::Maybe(inner) => inner.as_ref(), target => target };
    rtdb_query_columnar::plain_scalar(logical).is_some_and(|scalar| rtdb_query_columnar::copyable(scalar) && *target == LogicalType::Scalar(scalar.clone()))
}

fn struct_field<'a>(expr: &Expr, name: &str, schema: &Schema, batch: &'a ColumnBatch)
    -> Option<(usize, &'a StructArray, &'a ArrayRef, &'a Arc<ArrowField>, &'a LogicalType)> {
    let Expr::Column { id, .. } = expr else { return None; };
    let input = schema.position(*id)?;
    let Column::Arrow { array, field, logical: Some(logical) } = &batch.columns[input] else { return None; };
    let (parent, child, field, logical) = struct_child(array, field, logical, name)?;
    Some((input, parent, child, field, logical))
}

pub fn struct_child<'a>(array: &'a ArrayRef, field: &ArrowField, logical: &'a LogicalType, name: &str)
    -> Option<(&'a StructArray, &'a ArrayRef, &'a Arc<ArrowField>, &'a LogicalType)> {
    if !rtdb_query_columnar::stable_read_layout(logical, field) { return None; }
    let logical = match logical { LogicalType::Maybe(inner) => inner.as_ref(), logical => logical };
    let LogicalType::Struct(types) = logical else { return None; };
    let logical = types.get(name)?;
    if *logical == LogicalType::Nothing { return None; }
    let parent = array.as_any().downcast_ref::<StructArray>()?;
    let position = parent.fields().iter().position(|field| field.name() == name)?;
    Some((parent, parent.column(position), &parent.fields()[position], logical))
}

pub fn list_subscript(
    expression: &Expr, output: &LogicalType, schema: &Schema, batch: &ColumnBatch, execution: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    use std::collections::{HashMap, hash_map::Entry};
    use arrow_array::NullArray;
    use rtdb_columnar::ArrowCell;
    use rtdb_plan::{BinaryOp, UnaryOp};
    use rtdb_value::logical::ScalarType;
    use rtdb_query_columnar::{FundedArrowCell, size_error};

    fn literal_index(index: &Expr) -> Option<i64> {
        match index {
            Expr::Literal(Value::I64(index)) => Some(*index),
            Expr::Unary { op: UnaryOp::Negate, expr } => match expr.as_ref() {
                Expr::Literal(Value::I64(index)) => index.checked_neg(),
                _ => None,
            },
            Expr::Binary { op: BinaryOp::Subtract, left, right } if matches!(right.as_ref(), Expr::Literal(Value::I64(1))) => {
                match left.as_ref() {
                    Expr::Literal(_) | Expr::Unary { .. } => literal_index(left)?.checked_sub(1),
                    _ => None,
                }
            }
            _ => None,
        }
    }

    enum Input<'a> {
        Column(&'a Column, &'a Arc<MemoryReservation>),
        Parameter(FundedArrowCell<'a>),
    }

    let Expr::Subscript { expr, index, .. } = expression else { return Ok(None); };
    let literal = literal_index(index);
    let runtime = if literal.is_none() {
        let Some(index) = super::lists::RuntimeIndex::bind(index, schema, batch, execution) else { return Ok(None); };
        Some(index)
    } else { None };
    let literal = literal.and_then(|index| usize::try_from(index).ok());
    let (result_type, scalar) = match rtdb_query_columnar::plain_scalar(output) {
        Some(ScalarType::Utf8) => (DataType::Utf8, ScalarType::Utf8),
        Some(ScalarType::Binary) => (DataType::Binary, ScalarType::Binary),
        _ => return Ok(None),
    };
    if batch.len == 0 { return Ok(None); }
    let input = match expr.as_ref() {
        Expr::Column { id, .. } => {
            let Some(position) = schema.position(*id) else { return Ok(None); };
            Input::Column(&batch.columns[position], batch.column_reservation(position))
        }
        Expr::Parameter { index, .. } => {
            let cell = if let Some(cell) = execution.parameters.captured_arrow_cell(*index) {
                cell
            } else {
                let Some((source, row)) = execution.parameters.arrow_input(*index) else { return Ok(None); };
                let Some(owner) = source.buffer_backing() else { return Ok(None); };
                FundedArrowCell { array: source.batch().column(*index), field: &source.batch().schema_ref().fields()[*index],
                    logical: None, owner, row }
            };
            Input::Parameter(cell)
        }
        _ => return Ok(None),
    };
    let context = execution.work;
    let bound = batch.len.checked_mul(384).and_then(|bytes| bytes.checked_add(4096)).ok_or_else(size_error)?;
    let Ok(mut charge) = context.memory().reserve(bound) else { return Ok(None); };
    let mut sources = vec![None];
    let mut source_positions = HashMap::new();
    let mut picks = Vec::with_capacity(batch.len);
    for batch_row in 0..batch.len {
        context.check_cancelled_at(batch_row)?;
        let cell = match &input {
            Input::Column(column, owner) => {
                let Some(cell) = column.funded_arrow_cell(batch_row, owner) else { return Ok(None); };
                cell
            }
            Input::Parameter(cell) => Some(*cell),
        };
        let Some(FundedArrowCell { array, field, logical, owner, row }) = cell else {
            picks.push((0, 0));
            continue;
        };
        if !field.metadata().is_empty() || field.data_type() != array.data_type()
            || logical.is_some_and(|logical| !rtdb_query_columnar::stable_read_layout(logical, field))
        {
            return Ok(None);
        }
        let child = match field.data_type() {
            DataType::List(child) => array.as_any().downcast_ref::<ListArray>().map(|list| (child, list.values())),
            DataType::FixedSizeList(child, _) if runtime.is_none() => array.as_any().downcast_ref::<FixedSizeListArray>().map(|list| (child, list.values())),
            _ => None,
        };
        let Some((child, child_array)) = child else { return Ok(None); };
        if !child.metadata().is_empty() || child.data_type() != &result_type { return Ok(None); }
        if array.is_null(row) {
            picks.push((0, 0));
            continue;
        }
        let index = match &runtime {
            Some(index) => {
                let Some(index) = index.zero_based(batch_row) else { return Ok(None); };
                index
            }
            None => literal,
        };
        let Some((_, _, range)) = (ArrowCell { field, array: array.as_ref(), row }).sequence_range() else { return Ok(None); };
        let Some(child_row) = index.filter(|&index| index < range.len()).map(|index| range.start + index) else {
            picks.push((0, 0));
            continue;
        };
        if child_array.is_null(child_row) {
            picks.push((0, 0));
            continue;
        }
        let key = (Arc::as_ptr(child_array).cast::<()>(), Arc::as_ptr(child), Arc::as_ptr(owner));
        let source = match source_positions.entry(key) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                let field = ArrowField::new("value", result_type.clone(), child.is_nullable());
                let bytes = field.size().checked_add(256).ok_or_else(size_error)?;
                let charge = match context.memory().reserve_with_backing(bytes, std::iter::once(Arc::clone(owner))) {
                    Ok(charge) => charge,
                    Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => return Ok(None),
                    Err(error) => return Err(error),
                };
                let logical = LogicalType::Scalar(scalar.clone());
                let logical = if field.is_nullable() { logical.maybe() } else { logical };
                let id = sources.len();
                sources.push(Some((Arc::clone(child_array), Arc::new(field), Some(logical), Some(charge))));
                *entry.insert(id)
            }
        };
        picks.push((source, child_row));
    }
    drop(source_positions);
    let column = if sources.len() == 1 {
        drop((sources, picks));
        let field = Arc::new(ArrowField::new("value", DataType::Null, true));
        Column::Arrow { array: Arc::new(NullArray::new(batch.len)), field, logical: Some(LogicalType::Null) }
    } else {
        Column::Selected(SelectedColumn::new(sources, Arc::new(picks)))
    };
    Arc::get_mut(&mut charge).expect("List selection owns its reservation").shrink_to(rtdb_query_columnar::owned_projection_bytes(&column)?)?;
    Ok(Some((column, charge)))
}

fn project_struct_child(parent: &StructArray, child: &ArrayRef, field: &Arc<ArrowField>, logical: &LogicalType) -> Option<Column> {
    if parent.null_count() == 0 || child.data_type() == &DataType::Null {
        return Some(Column::Arrow { array: Arc::clone(child), field: Arc::clone(field), logical: Some(logical.clone()) });
    }
    if matches!(child.data_type(), DataType::Union(..) | DataType::RunEndEncoded(..)) { return None; }
    let nulls = NullBuffer::union(parent.nulls(), child.nulls());
    let data = child.to_data().into_builder().nulls(nulls).build().ok()?;
    let array = make_array(data);
    let field = Arc::new(field.as_ref().clone().with_nullable(true));
    Some(Column::Arrow { array, field, logical: Some(logical.clone().maybe()) })
}

fn list_columns<'a>(items: &[Expr], schema: &Schema, batch: &'a ColumnBatch) -> Option<(Vec<&'a dyn Array>, LogicalType)> {
    if items.len().checked_mul(batch.len)? > i32::MAX as usize { return None; }
    let mut arrays: Vec<&dyn Array> = Vec::with_capacity(items.len());
    let mut element = None;
    let mut nullable = false;
    for item in items {
        let Expr::Column { id, .. } = item else { return None; };
        let Column::Arrow { array, field, logical: Some(logical) } = &batch.columns[schema.position(*id)?] else { return None; };
        if *logical == LogicalType::Nothing || !rtdb_query_columnar::stable_read_layout(logical, field) || !rtdb_query_columnar::can_interleave_layout(array.as_ref(), true) {
            return None;
        }
        let ty = match logical { LogicalType::Maybe(ty) => ty.as_ref(), logical => logical };
        if element.is_some_and(|previous| previous != ty)
            || arrays.first().is_some_and(|previous| previous.data_type() != array.data_type()) { return None; }
        element = Some(ty);
        nullable |= logical.nullable() || array.logical_null_count() != 0;
        arrays.push(array.as_ref());
    }
    let logical = element?.clone();
    let logical = if nullable { logical.maybe() } else { logical };
    let child = rtdb_columnar::to_field("item", &logical).ok()?;
    (arrays.first()?.data_type() == child.data_type()).then_some((arrays, logical))
}

pub fn coalesce_selection(
    expr: &Expr, schema: &Schema, batch: &ColumnBatch, memory: &Arc<MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let args = match expr {
        Expr::Coalesce(args) => args,
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Coalesce) => args,
        _ => return Ok(None),
    };
    if batch.len == 0 { return Ok(None); }
    let bytes = args.len().checked_mul(size_of::<ProjectionInput<'_>>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(rtdb_query_columnar::size_error)?;
    let Ok(_inputs) = memory.reserve(bytes) else { return Ok(None); };
    let mut inputs = Vec::with_capacity(args.len());
    fn layout(field: &ArrowField, logical: Option<&LogicalType>) -> bool {
        let Some(logical) = logical.filter(|logical| rtdb_query_columnar::stable_read_layout(logical, field)) else { return false; };
        match field.data_type() {
            DataType::Null => field.is_nullable(),
            DataType::Union(fields, arrow_schema::UnionMode::Dense) if field.metadata().is_empty() => fields.iter().all(|(_, child)| {
                rtdb_query_columnar::scalar_layout(child.data_type()) && rtdb_columnar::from_field(child).is_ok_and(|ty| {
                    rtdb_columnar::leg_name(&ty).is_ok_and(|name| name == *child.name()) && layout(child, Some(&ty))
                })
            }),
            DataType::List(child) | DataType::FixedSizeList(child, _) if field.metadata().is_empty() && child.metadata().is_empty() => {
                matches!(child.data_type(), DataType::Float32 | DataType::Float64)
                    || rtdb_value::list_value::ListValue::supports_float_union(child.data_type())
            }
            data_type => rtdb_query_columnar::scalar_layout(data_type) && rtdb_query_columnar::plain_scalar(logical).is_some_and(rtdb_query_columnar::copyable),
        }
    }
    let mut direct_layout = None;
    let mut needs_selection = false;
    let mut literal_tail = None;
    for arg in args {
        let input = match arg {
            Expr::Literal(Value::Null | Value::Undefined) => continue,
            Expr::Literal(value) if literal(value) => { literal_tail = Some(value); break; }
            Expr::Column { id, .. } => {
                let Some(position) = schema.position(*id) else { return Ok(None); };
                let column = &batch.columns[position];
                if let Column::Arrow { field, logical, .. } = column {
                    let data_type = field.data_type();
                    let physical_and_scalar = (data_type, logical.as_ref().and_then(rtdb_query_columnar::plain_scalar));
                    needs_selection |= !rtdb_query_columnar::scalar_layout(data_type) || *direct_layout.get_or_insert(physical_and_scalar) != physical_and_scalar;
                }
                ProjectionInput::Stored(column, batch.column_reservation(position))
            }
            Expr::Field { .. } => {
                let Some((column, owner)) = shared_column(arg, schema, batch, memory)? else { return Ok(None); };
                needs_selection = true;
                ProjectionInput::Computed(column, owner)
            }
            Expr::Cast { expr, target: CastTarget::Fixed(target) } => {
                let Expr::Column { id, .. } = expr.as_ref() else { return Ok(None); };
                let Some(position) = schema.position(*id) else { return Ok(None); };
                let Some(column) = batch.columns.get(position).filter(|column| identity_cast(column, target)) else { return Ok(None); };
                needs_selection = true;
                ProjectionInput::Stored(column, batch.column_reservation(position))
            }
            _ => return Ok(None),
        };
        let (column, _) = input.parts();
        let compatible = match column {
            Column::Arrow { field, logical, .. } => layout(field, logical.as_ref()),
            Column::Selected(column) => {
                needs_selection = true;
                column.source_layouts().all(|(_, field, logical)| layout(field, logical))
            }
            Column::Values(_) => false,
        };
        if !compatible { return Ok(None); }
        inputs.push(input);
    }
    if !needs_selection { return Ok(None); }
    let tail = if let Some(value) = literal_tail {
        let Ok(bound) = rtdb_query_columnar::repeated_cell_bound(value, 1) else { return Ok(None); };
        let Ok(mut owner) = memory.reserve(bound) else { return Ok(None); };
        let Ok(column) = rtdb_query_columnar::repeat_cell(value, 1) else { return Ok(None); };
        Arc::get_mut(&mut owner).expect("The COALESCE literal owns its reservation")
            .shrink_to(rtdb_query_columnar::owned_projection_bytes(&column)?)?;
        Some((column, owner))
    } else { None };
    let picks = (0..batch.len).map(|row| inputs.iter().find_map(|input| {
        let (column, charge) = input.parts();
        let (array, field, _, offset) = column.arrow_cell(row)??;
        (rtdb_query_columnar::arrow_cell_is_null(field, array, offset) == Some(false)).then_some((column, charge, row))
    }).or_else(|| tail.as_ref().map(|(column, charge)| (column, charge, 0))));
    let selection = rtdb_query_columnar::take_arrow_rows(picks, batch.len, true, memory, None).and_then(|(column, mut charge)| {
        let bytes = column.retained_bytes()?;
        let lease = Arc::get_mut(&mut charge).expect("The COALESCE selection owns its reservation");
        if bytes <= lease.bytes() { lease.shrink_to(bytes)?; } else { lease.grow_to(bytes)?; }
        Ok((column, charge))
    });
    match selection {
        Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => Ok(None),
        result => result.map(Some),
    }
}

/// The first non-null argument per row. An argument the kernels can't compute, or one that raises an error the
/// evaluator might never reach, leaves the whole call to the evaluator.
fn coalesce(args: &[Expr], schema: &Schema, batch: &ColumnBatch, parameters: rtdb_expr::Parameters<'_>) -> Result<Option<Column>> {
    enum Arg { Constant(Value), Cells(Column) }
    let mut computed = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            Expr::Literal(Value::Null | Value::Undefined) => continue,
            Expr::Literal(value) => { computed.push(Arg::Constant(value.clone())); break; }
            arg => match column(arg, schema, batch, parameters) { Ok(Some(column)) => computed.push(Arg::Cells(column)), _ => return Ok(None) },
        }
    }
    let Some(last) = computed.iter().rposition(|arg| matches!(arg, Arg::Cells(_))) else { return Ok(None) };
    // Arguments of one plain scalar layout are interleaved in bulk, a constant as a one-cell array of that layout.
    let layout = computed.iter().find_map(|arg| match arg { Arg::Cells(Column::Arrow { array, logical: Some(logical), .. }) => Some((array.data_type().clone(), rtdb_query_columnar::plain_scalar(logical)?.clone())), _ => None });
    if let Some((data_type, scalar)) = layout.filter(|(data_type, scalar)| rtdb_query_columnar::copyable(scalar) && rtdb_query_columnar::scalar_layout(data_type) && *data_type != DataType::Null) {
        let logical = LogicalType::Scalar(scalar);
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(computed.len());
        for arg in &computed {
            let array = match arg {
                Arg::Cells(Column::Arrow { array, logical: Some(other), .. }) if array.data_type() == &data_type && rtdb_query_columnar::plain_scalar(other) == rtdb_query_columnar::plain_scalar(&logical) => Some(Arc::clone(array)),
                Arg::Constant(value) if value.logical_type() == logical => rtdb_columnar::copy_array(&logical, std::slice::from_ref(value)).ok().filter(|array| array.data_type() == &data_type),
                _ => None,
            };
            match array { Some(array) => arrays.push(array), None => break }
        }
        if arrays.len() == computed.len() {
            let picks = (0..batch.len).map(|row| match computed.iter().zip(&arrays).position(|(arg, array)| matches!(arg, Arg::Constant(_)) || array.is_valid(row)) {
                Some(index) if matches!(computed[index], Arg::Constant(_)) => (index, 0),
                Some(index) => (index, row),
                None => (last, row),
            }).collect::<Vec<_>>();
            let sources: Vec<&dyn Array> = arrays.iter().map(|array| array.as_ref()).collect();
            let array = arrow_select::interleave::interleave(&sources, &picks).map_err(|error| crate::invalid("column-coalesce", error))?;
            let field = Arc::new(ArrowField::new("value", data_type, true));
            return Ok(Some(Column::Arrow { array, field, logical: Some(logical) }));
        }
    }
    let mut values = Vec::with_capacity(batch.len);
    for row in 0..batch.len {
        let mut value = Value::Null;
        for arg in &computed {
            let cell = match arg { Arg::Constant(value) => value.clone(), Arg::Cells(column) => match column.value(row) { Ok(cell) => cell, Err(_) => return Ok(None) } };
            if !matches!(cell, Value::Null | Value::Undefined) { value = cell; break; }
        }
        if value.admit_expression_dates().is_err() || rtdb_expr::validate_projection_value(&value).is_err() { return Ok(None); }
        values.push(value);
    }
    Ok(Some(Column::Values(values)))
}

fn direct_struct(fields: &[(String, Expr)], schema: &Schema, batch: &ColumnBatch) -> bool {
    !fields.is_empty() && fields.iter().enumerate().all(|(index, (name, expression))| {
        if fields[..index].iter().any(|(key, _)| key == name) { return false; }
        let Expr::Column { id, .. } = expression else { return false; };
        let Some(position) = schema.position(*id) else { return false; };
        let Column::Arrow { field, logical: Some(logical), .. } = &batch.columns[position] else { return false; };
        *logical != LogicalType::Nothing && rtdb_query_columnar::stable_read_layout(logical, field)
            && !matches!(field.data_type(), DataType::Union(..) | DataType::RunEndEncoded(..))
    })
}

fn record_from_columns<'a>(width: usize, columns: impl Iterator<Item = (&'a str, &'a Column)>) -> Option<Column> {
    let mut arrow_fields = Vec::with_capacity(width);
    let mut arrays = Vec::with_capacity(width);
    let mut types = StructFields::new();
    for (name, column) in columns {
        let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return None; };
        let child = ArrowField::new(name, array.data_type().clone(), source.is_nullable() || array.null_count() != 0)
            .with_metadata(source.metadata().clone());
        arrow_fields.push(Arc::new(child));
        arrays.push(Arc::clone(array));
        types.insert(name.to_owned(), logical.clone());
    }
    let array = StructArray::try_new(arrow_fields.into(), arrays, None).ok()?;
    let field = Arc::new(ArrowField::new("value", array.data_type().clone(), false));
    Some(Column::Arrow { array: Arc::new(array), field, logical: Some(LogicalType::Struct(types)) })
}

fn row_copy_compatible(fields: &[rtdb_plan::Field], schema: &Schema, batch: &ColumnBatch) -> bool {
    !fields.is_empty() && fields.iter().enumerate().all(|(index, field)| {
        if fields[..index].iter().any(|other| other.name == field.name) { return false; }
        let Some(column) = schema.position(field.id).and_then(|position| batch.columns.get(position)) else { return false; };
        let Column::Arrow { array, field: source, logical: Some(logical) } = column else { return false; };
        let scalar = rtdb_query_columnar::plain_scalar(logical).is_some() && rtdb_query_columnar::scalar_layout(array.data_type()) && array.data_type() != &DataType::Null;
        let nested = matches!(array.data_type(), DataType::Struct(_) | DataType::List(_) | DataType::FixedSizeList(..))
            && rtdb_query_columnar::stable_read_layout(logical, source)
            && rtdb_columnar::to_field(source.name(), logical).is_ok_and(|field| field.data_type() == array.data_type());
        scalar || nested
    })
}

fn row_copy(fields: &[rtdb_plan::Field], schema: &Schema, batch: &ColumnBatch) -> Result<Option<Column>> {
    let Some(columns) = fields.iter().map(|field| schema.position(field.id).map(|position| &batch.columns[position])).collect::<Option<Vec<_>>>() else { return Ok(None) };
    if row_copy_compatible(fields, schema, batch) {
        let columns = fields.iter().zip(&columns).map(|(field, column)| (field.name.as_str(), *column));
        return Ok(record_from_columns(fields.len(), columns));
    }
    let mut values = Vec::with_capacity(batch.len);
    for row in 0..batch.len {
        let mut document = StructFields::new();
        for (field, column) in fields.iter().zip(&columns) {
            match column.value(row) { Ok(value) => { document.insert(field.name.clone(), value); } Err(_) => return Ok(None) }
        }
        let mut value = Value::Struct(document);
        if value.admit_expression_dates().is_err() { return Ok(None); }
        values.push(value);
    }
    Ok(Some(Column::Values(values)))
}

pub fn validate_kernel_projection(expression: &Expr, column: &Column) -> Result<()> {
    if !matches!(expression, Expr::Column { .. } | Expr::RowCopy(_))
        && let Column::Arrow { field, array, .. } = column
    {
        rtdb_columnar::validate_projected_decimals(field, array.as_ref())?;
    }
    Ok(())
}

pub(super) enum ProjectionInput<'a> {
    Stored(&'a Column, &'a Arc<MemoryReservation>),
    Computed(Column, Arc<MemoryReservation>),
}

impl ProjectionInput<'_> {
    pub(super) fn parts(&self) -> (&Column, &Arc<MemoryReservation>) {
        match self {
            Self::Stored(column, owner) => (column, owner),
            Self::Computed(column, owner) => (column, owner),
        }
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_plan::Field;
    use rtdb_query_columnar::relayout_output;
    use rtdb_value::logical::ScalarType;

    #[test]
    fn arrow_coalesce_text_lane_retains_both_vector_layouts() {
        let memory = MemoryBudget::new(1 << 20);
        let left = Value::FixedSizeList(vec![Value::F32(-0.0), Value::Null].into());
        let right = Value::list(vec![Value::F64(1.0)]);
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (id, name, value, cells) in [
            (0, "left", &left, [left.clone(), Value::Null, Value::Null]),
            (1, "right", &right, [right.clone(), right.clone(), Value::Null]),
        ] {
            let logical = value.logical_type().maybe();
            let field = Arc::new(rtdb_columnar::to_field(name, &logical).unwrap());
            let array = rtdb_columnar::copy_array(&logical, &cells).unwrap();
            columns.push(Column::Arrow { array, field, logical: Some(logical.clone()) });
            fields.push(Field { id: rtdb_plan::ColumnId(id), name: name.into(), qualifier: None,
                qualified_only: false, unnamed: false, data_type: logical });
        }
        let expr = rtdb_plan::Expr::Coalesce(fields.iter().map(Field::expression).collect());
        let schema = rtdb_plan::Schema::new(fields).unwrap();
        let batch = ColumnBatch::settled(columns, 3, memory.reserve(4096).unwrap()).unwrap();
        let (column, _charge) = coalesce_selection(&expr, &schema, &batch, &memory).unwrap().unwrap();
        for (row, expected) in [left, right].into_iter().enumerate() {
            let (input, ..) = batch.columns[row].arrow_cell(row).unwrap().unwrap();
            let (retained, ..) = column.arrow_cell(row).unwrap().unwrap();
            assert!(std::ptr::eq(retained, input));
            assert_eq!(column.value(row).unwrap(), expected);
        }
        assert_eq!(column.value(2).unwrap(), Value::Null);
    }

    #[test]
    fn arrow_coalesce_text_lane_retains_selected_scalar_winners_and_custody() {
        use rtdb_plan::{ColumnId, Expr, Schema};

        let memory = MemoryBudget::new(1 << 20);
        let text = Value::Utf8("e\u{301}\0😀".into());
        let number = Value::I32(7);
        let types = [text.logical_type().join(&LogicalType::Scalar(ScalarType::Bool)).maybe(), number.logical_type().maybe()];
        let schema = Schema::new(types.iter().enumerate().map(|(index, ty)| Field {
            id: ColumnId(index as u32), name: format!("input{index}"), qualifier: None,
            qualified_only: false, unnamed: false, data_type: ty.clone(),
        }).collect()).unwrap();
        let text_array = rtdb_columnar::copy_array(&types[0], &[Value::Null, text.clone(), Value::Bool(true)]).unwrap();
        let number_array = rtdb_columnar::copy_array(&types[1], &[Value::I32(1), number.clone(), Value::Null]).unwrap();
        let selected = Column::Selected(SelectedColumn::new(vec![Some((
            Arc::clone(&text_array), Arc::new(rtdb_columnar::to_field("input0", &types[0]).unwrap()), Some(types[0].clone()), None,
        )), None], Arc::new(vec![(0, 1), (1, 0), (0, 0)])));
        let direct = Column::Arrow {
            array: Arc::clone(&number_array), field: Arc::new(rtdb_columnar::to_field("input1", &types[1]).unwrap()), logical: Some(types[1].clone()),
        };
        let batch = ColumnBatch::settled(vec![selected, direct], 3, memory.reserve(4096).unwrap()).unwrap();
        let backing = Arc::downgrade(batch.column_reservation(0));
        let args = schema.fields().iter().map(Field::expression).collect::<Vec<_>>();
        let expression = Expr::Coalesce(args.clone());
        let (column, charge) = coalesce_selection(&expression, &schema, &batch, &memory).unwrap().unwrap();
        for (row, source) in [text_array, number_array].iter().enumerate() {
            let (array, _, _, offset) = column.arrow_cell(row).unwrap().unwrap();
            assert!(std::ptr::eq(array, source.as_ref()));
            assert_eq!(offset, 1);
        }
        let ty = expression.data_type();
        let field = rtdb_columnar::to_field("output", &ty).unwrap();
        let (array, output_charge) = relayout_output(&column, &ty, &field, &memory).unwrap().unwrap();
        for (row, value) in [text.clone(), number.clone(), Value::Null].into_iter().enumerate() {
            assert_eq!(rtdb_columnar::read_value(&field, array.as_ref(), row).unwrap(), value);
        }

        let tail = Value::Utf8("fallback".into());
        let expression = Expr::Coalesce([args, vec![Expr::Literal(tail.clone())]].concat());
        let (with_tail, tail_charge) = coalesce_selection(&expression, &schema, &batch, &memory).unwrap().unwrap();
        drop(batch);
        assert!(backing.upgrade().is_some());
        assert!(matches!(with_tail, Column::Selected(_)));
        assert_eq!(with_tail.value(0).unwrap(), text);
        assert_eq!(with_tail.value(1).unwrap(), number);
        assert_eq!(with_tail.value(2).unwrap(), tail);
        drop((with_tail, tail_charge, column, charge, array, output_charge));
        assert!(backing.upgrade().is_none());
        assert_eq!(memory.used_bytes(), 0);
    }
}
