use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, StringArray,
    builder::{
        BooleanBuilder, Date32Builder, DurationMicrosecondBuilder, Float32Builder, Float64Builder, Int8Builder,
        Int16Builder, Int32Builder, Int64Builder, StringBuilder, TimestampMicrosecondBuilder,
    },
};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::Expr;
use rtdb_query_columnar::{Column, ColumnBatch, observed_scalar_column, plain_scalar, size_error};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result, value::Value};

use crate::projection;

/// A page of row-evaluated cells, written straight into the builder of its declared scalar type until a cell
/// outside that type demotes the page to owned values.
pub struct ProjectionValues {
    rows: usize,
    cells: ProjectionCells,
}

#[doc(hidden)]
pub enum ProjectionCells {
    Dynamic(Vec<Value>),
    Bool(BooleanBuilder),
    I8(Int8Builder),
    I16(Int16Builder),
    I32(Int32Builder),
    I64(Int64Builder),
    F32(Float32Builder),
    F64(Float64Builder),
    // `scalar_result_type` tells zones apart by name, so a cell joins the builder only under exactly its zone.
    Timestamp { builder: TimestampMicrosecondBuilder, timezone: Option<String> },
    Date(Date32Builder),
    Duration(DurationMicrosecondBuilder),
    Text(StringBuilder),
}

impl ProjectionValues {
    #[doc(hidden)]
    pub fn builder(&self) -> &ProjectionCells { &self.cells }

    pub fn text_builder(&mut self) -> Option<&mut StringBuilder> {
        match &mut self.cells {
            ProjectionCells::Text(builder) => Some(builder),
            _ => None,
        }
    }

    pub fn new(expression: &Expr, output: &LogicalType, len: usize, input: Option<(&rtdb_plan::Schema, &ColumnBatch)>) -> Self {
        use rtdb_value::logical::TimeUnit;
        if plain_scalar(output) == Some(&ScalarType::Utf8)
            && let Some(width) = text_result_width(expression, input)
            && let Some(payload) = len.checked_mul(width).filter(|bytes| *bytes <= i32::MAX as usize)
            && let Some(value_slots) = len.checked_mul(size_of::<Value>())
            && len.checked_add(1).and_then(|offsets| offsets.checked_mul(size_of::<i32>()))
                .and_then(|offsets| offsets.checked_add(payload))
                .and_then(|bytes| bytes.checked_add(len.div_ceil(8) + 512))
                .is_some_and(|bound| bound <= value_slots)
        {
            return Self { rows: len, cells: ProjectionCells::Text(StringBuilder::with_capacity(len, payload)) };
        }
        let cells = match plain_scalar(output) {
            Some(ScalarType::Bool) => ProjectionCells::Bool(BooleanBuilder::with_capacity(len)),
            Some(ScalarType::I8) => ProjectionCells::I8(Int8Builder::with_capacity(len)),
            Some(ScalarType::I16) => ProjectionCells::I16(Int16Builder::with_capacity(len)),
            Some(ScalarType::I32) => ProjectionCells::I32(Int32Builder::with_capacity(len)),
            Some(ScalarType::I64) => ProjectionCells::I64(Int64Builder::with_capacity(len)),
            Some(ScalarType::F32) => ProjectionCells::F32(Float32Builder::with_capacity(len)),
            Some(ScalarType::F64) => ProjectionCells::F64(Float64Builder::with_capacity(len)),
            Some(ScalarType::Timestamp { unit: TimeUnit::Microsecond, timezone }) => ProjectionCells::Timestamp {
                builder: TimestampMicrosecondBuilder::with_capacity(len).with_timezone_opt(timezone.as_deref()),
                timezone: timezone.clone(),
            },
            Some(ScalarType::DateDay) => ProjectionCells::Date(Date32Builder::with_capacity(len)),
            Some(ScalarType::Duration(TimeUnit::Microsecond)) => ProjectionCells::Duration(DurationMicrosecondBuilder::with_capacity(len)),
            _ => ProjectionCells::Dynamic(Vec::with_capacity(len)),
        };
        Self { rows: len, cells }
    }

    pub fn dynamic(rows: usize) -> Self { Self { rows, cells: ProjectionCells::Dynamic(Vec::with_capacity(rows)) } }

    /// `lease` already holds the page's value slots; a demotion charges it for the builder's buffers only while it
    /// copies them out.
    pub fn push(&mut self, value: Value, lease: &mut MemoryReservation) -> Result<()> {
        let Some(value) = self.cells.append(value) else { return Ok(()); };
        self.demote(lease)?.push(value);
        Ok(())
    }

    fn demote(&mut self, lease: &mut MemoryReservation) -> Result<&mut Vec<Value>> {
        use arrow_array::{cast::AsArray, types::{
            Date32Type, DurationMicrosecondType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
            TimestampMicrosecondType,
        }};
        use rtdb_value::logical::TimeUnit;
        let array: ArrayRef = match std::mem::replace(&mut self.cells, ProjectionCells::Dynamic(Vec::new())) {
            ProjectionCells::Dynamic(values) => {
                self.cells = ProjectionCells::Dynamic(values);
                let ProjectionCells::Dynamic(values) = &mut self.cells else { unreachable!() };
                return Ok(values);
            }
            ProjectionCells::Bool(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::I8(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::I16(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::I32(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::I64(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::F32(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::F64(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::Timestamp { mut builder, .. } => Arc::new(builder.finish()),
            ProjectionCells::Date(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::Duration(mut cells) => Arc::new(cells.finish()),
            ProjectionCells::Text(mut cells) => Arc::new(cells.finish()),
        };
        let retained = lease.bytes();
        lease.grow_to(retained.checked_add(array.get_array_memory_size()).ok_or_else(size_error)?)?;
        let mut values = Vec::with_capacity(self.rows);
        let rows = 0..array.len();
        let cell = |row: usize, value: Value| if array.is_null(row) { Value::Null } else { value };
        match array.data_type() {
            DataType::Boolean => {
                let cells = array.as_boolean();
                values.extend(rows.map(|row| cell(row, Value::Bool(cells.value(row)))));
            }
            DataType::Int8 => {
                let cells = array.as_primitive::<Int8Type>();
                values.extend(rows.map(|row| cell(row, Value::I8(cells.value(row)))));
            }
            DataType::Int16 => {
                let cells = array.as_primitive::<Int16Type>();
                values.extend(rows.map(|row| cell(row, Value::I16(cells.value(row)))));
            }
            DataType::Int32 => {
                let cells = array.as_primitive::<Int32Type>();
                values.extend(rows.map(|row| cell(row, Value::I32(cells.value(row)))));
            }
            DataType::Int64 => {
                let cells = array.as_primitive::<Int64Type>();
                values.extend(rows.map(|row| cell(row, Value::I64(cells.value(row)))));
            }
            DataType::Float32 => {
                let cells = array.as_primitive::<Float32Type>();
                values.extend(rows.map(|row| cell(row, Value::F32(cells.value(row)))));
            }
            DataType::Float64 => {
                let cells = array.as_primitive::<Float64Type>();
                values.extend(rows.map(|row| cell(row, Value::F64(cells.value(row)))));
            }
            DataType::Timestamp(_, timezone) => {
                let cells = array.as_primitive::<TimestampMicrosecondType>();
                values.extend(rows.map(|row| if cells.is_null(row) { Value::Null } else {
                    Value::Timestamp { value: cells.value(row), unit: TimeUnit::Microsecond, timezone: timezone.as_deref().map(str::to_owned) }
                }));
            }
            DataType::Date32 => {
                let cells = array.as_primitive::<Date32Type>();
                values.extend(rows.map(|row| cell(row, Value::DateDay(cells.value(row)))));
            }
            DataType::Duration(_) => {
                let cells = array.as_primitive::<DurationMicrosecondType>();
                values.extend(rows.map(|row| cell(row, Value::Duration { value: cells.value(row), unit: TimeUnit::Microsecond })));
            }
            DataType::Utf8 => {
                values.extend(array.as_string::<i32>().iter().map(|text| text.map_or(Value::Null, |text| Value::Utf8(text.to_owned()))));
            }
            _ => unreachable!("Only the typed projection builders demote"),
        }
        drop(array);
        lease.shrink_to(retained)?;
        self.cells = ProjectionCells::Dynamic(values);
        let ProjectionCells::Dynamic(values) = &mut self.cells else { unreachable!() };
        Ok(values)
    }

    pub fn finish(self) -> Result<Column> {
        match self.cells {
            ProjectionCells::Dynamic(values) => Ok(Column::Values(values)),
            ProjectionCells::Bool(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::I8(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::I16(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::I32(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::I64(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::F32(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::F64(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::Timestamp { mut builder, .. } => observed_scalar_column(builder.finish()),
            ProjectionCells::Date(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::Duration(mut values) => observed_scalar_column(values.finish()),
            ProjectionCells::Text(mut values) => observed_scalar_column(values.finish()),
        }
    }
}

impl ProjectionCells {
    /// Writes a cell of the builder's type, or hands back one outside it.
    fn append(&mut self, value: Value) -> Option<Value> {
        use rtdb_value::logical::TimeUnit;
        match (self, value) {
            (Self::Dynamic(values), value) => values.push(value),
            (Self::Bool(values), Value::Bool(value)) => values.append_value(value),
            (Self::Bool(values), Value::Null) => values.append_null(),
            (Self::I8(values), Value::I8(value)) => values.append_value(value),
            (Self::I8(values), Value::Null) => values.append_null(),
            (Self::I16(values), Value::I16(value)) => values.append_value(value),
            (Self::I16(values), Value::Null) => values.append_null(),
            (Self::I32(values), Value::I32(value)) => values.append_value(value),
            (Self::I32(values), Value::Null) => values.append_null(),
            (Self::I64(values), Value::I64(value)) => values.append_value(value),
            (Self::I64(values), Value::Null) => values.append_null(),
            (Self::F32(values), Value::F32(value)) => values.append_value(value),
            (Self::F32(values), Value::Null) => values.append_null(),
            (Self::F64(values), Value::F64(value)) => values.append_value(value),
            (Self::F64(values), Value::Null) => values.append_null(),
            (Self::Timestamp { builder, timezone }, Value::Timestamp { value, unit: TimeUnit::Microsecond, timezone: zone })
                if zone == *timezone => builder.append_value(value),
            (Self::Timestamp { builder, .. }, Value::Null) => builder.append_null(),
            (Self::Date(values), Value::DateDay(value)) => values.append_value(value),
            (Self::Date(values), Value::Null) => values.append_null(),
            (Self::Duration(values), Value::Duration { value, unit: TimeUnit::Microsecond }) => values.append_value(value),
            (Self::Duration(values), Value::Null) => values.append_null(),
            (Self::Text(values), Value::Utf8(value)) => values.append_value(value),
            (Self::Text(values), Value::Null) => values.append_null(),
            (_, value) => return Some(value),
        }
        None
    }
}

fn text_result_width(expression: &Expr, input: Option<(&rtdb_plan::Schema, &ColumnBatch)>) -> Option<usize> {
    let child = |value: &Expr| stacker::maybe_grow(128 * 1024, 2 * 1024 * 1024, || text_result_width(value, input));
    match expression {
        Expr::Literal(Value::Null) => Some(0),
        Expr::Literal(Value::Utf8(text)) => Some(text.len()),
        Expr::Case { branches, otherwise } | Expr::SimpleCase { branches, otherwise, .. } => {
            branches.iter().map(|(_, value)| value).chain([otherwise.as_ref()]).try_fold(0, |width, value| {
                child(value).map(|next| width.max(next))
            })
        }
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Nullif) && args.len() == 2 => child(&args[0]),
        Expr::Call { name, args, .. } if name.is(rtdb_plan::BuiltinFunction::Least) || name.is(rtdb_plan::BuiltinFunction::Greatest) => {
            args.iter().try_fold(0, |width, arg| child(arg).map(|next| width.max(next)))
        }
        Expr::Column { .. } | Expr::Field { .. } => {
            let (schema, batch) = input?;
            let (base, child) = match expression {
                Expr::Field { expr, name, .. } => (expr.as_ref(), Some(name.as_str())),
                base => (base, None),
            };
            let Expr::Column { id, .. } = base else { return None; };
            let position = schema.position(*id)?;
            let width = |array: &ArrayRef, field: &ArrowField, logical: Option<&LogicalType>| {
                let (array, field, logical) = if let Some(name) = child {
                    let (_, array, field, logical) = projection::struct_child(array, field, logical?, name)?;
                    (array, field.as_ref(), Some(logical))
                } else {
                    (array, field, logical)
                };
                if !field.metadata().is_empty() || field.data_type() != array.data_type() { return None; }
                if field.data_type() == &DataType::Null && field.is_nullable()
                    && logical.is_none_or(|ty| *ty == LogicalType::Null)
                {
                    return Some(0);
                }
                if !logical.is_none_or(|ty| plain_scalar(ty) == Some(&ScalarType::Utf8) && ty.nullable() == field.is_nullable()) { return None; }
                let array = array.as_any().downcast_ref::<StringArray>()?;
                Some(array.value_offsets().windows(2).map(|pair| (pair[1] - pair[0]) as usize).max().unwrap_or(0))
            };
            match batch.columns.get(position)? {
                Column::Arrow { array, field, logical } => width(array, field, logical.as_ref()),
                Column::Selected(selected) => selected.sources.iter().flatten().try_fold(0, |max, (array, field, logical, _)| {
                    width(array, field, logical.as_ref()).map(|next| max.max(next))
                }),
                Column::Values(_) => None,
            }
        }
        _ => None,
    }
}
