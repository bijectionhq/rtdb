use arrow_array::{Array, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field};
use rtdb_value::{error::{Anomaly, Result}, logical::{LogicalType, ScalarType}};

use crate::values::held_type;

pub enum TextCell<'a> {
    Missing,
    Utf8(&'a str),
    Other,
}

/// Borrows an ordinary string from a logical Arrow cell, including a union leg or a run end.
pub fn text_cell<'a>(logical: &LogicalType, field: &Field, array: &'a dyn Array, row: usize) -> Result<TextCell<'a>> {
    if row >= array.len() || array.data_type() != field.data_type() {
        return Err(invalid("Text cell is outside its Arrow layout"));
    }
    let logical = match logical {
        LogicalType::Maybe(inner) => inner.as_ref(),
        ty => ty,
    };
    if let Some(held) = crate::parts::held(field, array, row).map_err(|_| invalid("Text cell has no union leg or run"))? {
        return text_cell(held_type(logical, &held)?.as_ref(), held.field, held.array, held.row);
    }
    if array.is_null(row) { return Ok(TextCell::Missing); }
    match logical {
        LogicalType::Null | LogicalType::Nothing => Ok(TextCell::Missing),
        LogicalType::Scalar(ScalarType::Utf8) => array.as_any().downcast_ref::<StringArray>()
            .map(|strings| TextCell::Utf8(strings.value(row))).ok_or_else(|| invalid("Text has an unsupported Arrow array")),
        _ => Ok(TextCell::Other),
    }
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::TEXT_CELL, message)
}

/// Finds the concrete non-null cell selected by Arrow union and run-end columns.
pub fn selected_cell<'a>(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<Option<(&'a Field, &'a dyn Array, usize)>> {
    if row >= array.len() || array.data_type() != field.data_type() { return Err(invalid("Cell is outside its Arrow layout")); }
    if let Some(held) = crate::parts::held(field, array, row).map_err(|_| invalid("Cell has no union leg or run"))? {
        return selected_cell(held.field, held.array, held.row);
    }
    Ok(if array.is_null(row) { None } else { Some((field, array, row)) })
}

/// Borrows an ordinary Binary value from the active Arrow cell.
pub fn binary_cell<'a>(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<Option<&'a [u8]>> {
    let Some((field, array, row)) = selected_cell(field, array, row)? else { return Ok(None); };
    if field.data_type() != &DataType::Binary || field.metadata().contains_key(crate::EXTENSION_NAME_KEY) {
        return Err(Anomaly::from_code(crate::errors::BINARY_CELL, "Expected an ordinary Binary cell"));
    }
    Ok(Some(array.as_binary::<i32>().value(row)))
}
