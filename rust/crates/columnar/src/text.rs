use arrow_array::{Array, StringArray, cast::AsArray};
use arrow_schema::{DataType, Field};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::logical::{LogicalType, ScalarType}};

use crate::{cell_step, parts::held_type};

pub enum TextCell<'a> {
    Missing,
    Utf8(&'a str),
    Other,
}

/// Borrows an ordinary string from a logical Arrow cell, including a union leg or a run end.
pub fn text_cell<'a>(logical: &LogicalType, field: &Field, array: &'a dyn Array, row: usize) -> Result<TextCell<'a>> {
    if !cell_step::cell_layout_valid(array.data_type() == field.data_type(), row, array.len()) {
        return Err(invalid("Text cell is outside its Arrow layout"));
    }
    let logical = crate::nonnull(logical);
    if let Some(held) = crate::parts::held(field, array, row).map_err(|_| invalid("Text cell has no union leg or run"))? {
        return text_cell(held_type(logical, &held)?.as_ref(), held.field, held.array, held.row);
    }
    plain_text(logical, array, row)
}

fn plain_text<'a>(logical: &LogicalType, array: &'a dyn Array, row: usize) -> Result<TextCell<'a>> {
    if cell_step::cell_is_null_value(matches!(logical, LogicalType::Null | LogicalType::Nothing), array.is_null(row)) {
        return Ok(TextCell::Missing);
    }
    match logical {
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
    if !cell_step::cell_layout_valid(array.data_type() == field.data_type(), row, array.len()) {
        return Err(invalid("Cell is outside its Arrow layout"));
    }
    if let Some(held) = crate::parts::held(field, array, row).map_err(|_| invalid("Cell has no union leg or run"))? {
        return selected_cell(held.field, held.array, held.row);
    }
    Ok(if array.is_null(row) { None } else { Some((field, array, row)) })
}

/// Borrows an ordinary Binary value from the active Arrow cell.
pub fn binary_cell<'a>(field: &'a Field, array: &'a dyn Array, row: usize) -> Result<Option<&'a [u8]>> {
    let Some((field, array, row)) = selected_cell(field, array, row)? else { return Ok(None); };
    if !cell_step::ordinary_binary(field.data_type() == &DataType::Binary, field.metadata().contains_key(crate::EXTENSION_NAME_KEY)) {
        return Err(Anomaly::from_code(crate::errors::BINARY_CELL, "Expected an ordinary Binary cell"));
    }
    Ok(Some(array.as_binary::<i32>().value(row)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_rejects_a_foreign_layout_and_hides_missing_payloads() {
        let texts = StringArray::from(vec![Some("a"), None]);
        let field = Field::new("x", DataType::Utf8, true);
        let ty = LogicalType::Scalar(ScalarType::Utf8);
        assert!(matches!(text_cell(&ty, &field, &texts, 0), Ok(TextCell::Utf8("a"))));
        assert!(matches!(text_cell(&ty, &field, &texts, 1), Ok(TextCell::Missing)));
        assert!(matches!(text_cell(&LogicalType::Nothing, &field, &texts, 0), Ok(TextCell::Missing)));
        assert!(text_cell(&ty, &field, &texts, 2).is_err());
        assert!(text_cell(&ty, &Field::new("x", DataType::Binary, true), &texts, 0).is_err());
    }

    #[test]
    fn extension_bytes_are_not_ordinary_binary_and_nulls_have_no_payload() {
        let bytes = arrow_array::BinaryArray::from(vec![Some(&b"x"[..]), None]);
        let field = Field::new("x", DataType::Binary, true);
        assert_eq!(binary_cell(&field, &bytes, 0).unwrap(), Some(&b"x"[..]));
        assert!(binary_cell(&field, &bytes, 2).is_err());
        let extended = field.with_metadata([(crate::EXTENSION_NAME_KEY, "opaque")]);
        assert!(binary_cell(&extended, &bytes, 0).is_err());
        assert_eq!(binary_cell(&extended, &bytes, 1).unwrap(), None);
    }
}
