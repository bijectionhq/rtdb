use std::sync::Arc;

use arrow_array::{Array, StringArray};
use arrow_schema::DataType;
use rtdb_columnar::EXTENSION_NAME_KEY;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{CastTarget, Expr, Schema};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result, uri::UriParts, value::Value};

use {rtdb_query_columnar::{Column, ColumnBatch, plain_scalar}, super::{binary::Input, text}};
use crate::ProjectionInputs;

pub fn tagged_text_column(
    expr: &Expr,
    output: &LogicalType,
    schema: &Schema,
    batch: &ColumnBatch,
    execution: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    if batch.len == 0 {
        return Ok(None);
    }
    match plain_scalar(output) {
        Some(ScalarType::Utf8) => component(expr, schema, batch, execution),
        Some(output @ (ScalarType::Keyword | ScalarType::Uri)) => {
            construct(expr, output, schema, batch, execution)
        }
        _ => Ok(None),
    }
}

fn component(
    expr: &Expr,
    schema: &Schema,
    batch: &ColumnBatch,
    execution: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let Expr::Call { name, args, .. } = expr else {
        return Ok(None);
    };
    let [source] = args.as_slice() else {
        return Ok(None);
    };
    let (scalar, select): (ScalarType, fn(&str) -> Option<Option<&str>>) = if name.is(rtdb_plan::BuiltinFunction::Namespace) {
        (ScalarType::Keyword, |value| {
            Some(value.split_once('/').map(|(namespace, _)| namespace))
        })
    } else if name.is(rtdb_plan::BuiltinFunction::LocalName) {
        (ScalarType::Keyword, |value| {
            Some(Some(
                value.split_once('/').map_or(value, |(_, local)| local),
            ))
        })
    } else if name.is(rtdb_plan::BuiltinFunction::UriScheme) {
        (ScalarType::Uri, |value| {
            Some(UriParts::parse(value).ok()?.scheme())
        })
    } else if name.is(rtdb_plan::BuiltinFunction::UriHost) {
        (ScalarType::Uri, |value| {
            Some(UriParts::parse(value).ok()?.host())
        })
    } else {
        return Ok(None);
    };
    let Some(input) = Input::bind(
        source,
        schema,
        batch,
        execution,
        |ty| *ty == LogicalType::Null || plain_scalar(ty) == Some(&scalar),
        |expr| match (expr, &scalar) {
            (Expr::Literal(Value::Keyword(keyword)), ScalarType::Keyword) => Some(keyword.as_str()),
            (Expr::Literal(Value::Uri(uri)), ScalarType::Uri) => Some(uri.as_str()),
            _ => None,
        },
    ) else {
        return Ok(None);
    };
    text::project_slices(batch.len, execution.work, &ScalarType::Utf8, |row| {
        let Some(value) = tagged_text(&input, row, &scalar)? else {
            return Some(None);
        };
        select(value)
    })
}

fn construct(
    expr: &Expr,
    output: &ScalarType,
    schema: &Schema,
    batch: &ColumnBatch,
    execution: &ProjectionInputs<'_>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let (source, cast) = match expr {
        Expr::Cast { expr, target } => {
            let mut target = target;
            while let CastTarget::Checked { target: inner, .. } = target {
                target = inner;
            }
            if !matches!(target, CastTarget::Fixed(target) if plain_scalar(target) == Some(output))
            {
                return Ok(None);
            }
            (expr.as_ref(), true)
        }
        Expr::Call { name, args, .. }
            if *output == ScalarType::Keyword && name.is(rtdb_plan::BuiltinFunction::Keyword) =>
        {
            let [source] = args.as_slice() else {
                return Ok(None);
            };
            (source, false)
        }
        _ => return Ok(None),
    };
    let Some(source) = text::TextInput::bind_text(source, schema, batch, execution) else {
        return Ok(None);
    };
    text::project_slices(batch.len, execution.work, output, |row| {
        let Some(mut value) = source.text(row)? else {
            return Some(None);
        };
        if *output == ScalarType::Uri {
            UriParts::parse(value).ok()?;
        } else if cast {
            value = value.strip_prefix(':').unwrap_or(value);
        }
        Some(Some(value))
    })
}

fn tagged_text<'a>(
    input: &Input<'a, &'a str>,
    row: usize,
    scalar: &ScalarType,
) -> Option<Option<&'a str>> {
    let (array, field, logical, row) = match input {
        Input::Column(column) => {
            let Some(cell) = column.arrow_cell(row)? else {
                return Some(None);
            };
            cell
        }
        Input::Parameter(cell) => (cell.array, cell.field, None, cell.row),
        Input::Literal(value) => return Some(*value),
    };
    if field.data_type() != array.data_type() || row >= array.len() {
        return None;
    }
    if field.data_type() == &DataType::Null && field.is_nullable() && field.metadata().is_empty() {
        return logical
            .is_none_or(|ty| *ty == LogicalType::Null)
            .then_some(None);
    }
    if field.data_type() != &DataType::Utf8 || field.metadata().len() != 1 {
        return None;
    }
    let extension = match scalar {
        ScalarType::Keyword => "xt/clj-keyword",
        ScalarType::Uri => "uri",
        _ => return None,
    };
    if field.metadata().get(EXTENSION_NAME_KEY).map(String::as_str) != Some(extension)
        || logical.is_some_and(|ty| plain_scalar(ty) != Some(scalar))
    {
        return None;
    }
    let array = array.as_any().downcast_ref::<StringArray>()?;
    Some(array.is_valid(row).then(|| array.value(row)))
}
