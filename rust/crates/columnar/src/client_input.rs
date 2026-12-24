//! What is refused in a parameter or an Arrow batch of a client. Neither Arrow nor the value checks it.

use arrow_array::{ArrayRef, cast::AsArray, types::{UInt8Type, UInt16Type, UInt32Type, UInt64Type}};
use arrow_schema::{DataType, Fields};
use rtdb_value::{error::{Anomaly, Result}, value::Value};

use crate::{ArrowCell, decimal::check_leaf_cells};

/// Refuses an Arrow batch that holds a decimal of more digits than its type declares, or an unsigned integer above
/// the largest signed integer of its width. Every entry that takes an Arrow batch of a client for SQL calls it.
pub fn validate_client_columns<'a>(fields: &Fields, columns: impl IntoIterator<Item = &'a ArrayRef>) -> Result<()> {
    fields.iter().zip(columns).enumerate().try_for_each(|(index, (field, column))| {
        crate::validate_projected_decimals(field, column.as_ref())?;
        check_leaf_cells(field, column.as_ref(), DataType::is_unsigned_integer, &|cell| match unsigned_cell(cell) {
            Some((value, width)) if beyond_signed(value, width) =>
                Err(unsigned_range(&format!("Column {} (\"{}\")", index + 1, field.name()), value, width)),
            _ => Ok(()),
        })
    })
}

/// Refuses a parameter of an SQL or XTQL statement that holds an unsigned integer above the largest signed integer of its width.
pub fn validate_client_parameters(parameters: &[Value]) -> Result<()> {
    parameters.iter().enumerate().try_for_each(|(index, parameter)| match lost_unsigned(parameter) {
        Some((value, width)) => Err(unsigned_range(&format!("Parameter {}", index + 1), value, width)),
        None => Ok(()),
    })
}

/// Whether the signed integer of `width` bits, as which SQL reads an unsigned one, cannot hold `value`.
fn beyond_signed(value: u64, width: u32) -> bool { value >> (width - 1) != 0 }

fn unsigned_cell(ArrowCell { array, row, .. }: ArrowCell<'_>) -> Option<(u64, u32)> {
    Some(match array.data_type() {
        DataType::UInt8 => (array.as_primitive::<UInt8Type>().value(row).into(), 8),
        DataType::UInt16 => (array.as_primitive::<UInt16Type>().value(row).into(), 16),
        DataType::UInt32 => (array.as_primitive::<UInt32Type>().value(row).into(), 32),
        DataType::UInt64 => (array.as_primitive::<UInt64Type>().value(row), 64),
        _ => return None,
    })
}

fn lost_unsigned(value: &Value) -> Option<(u64, u32)> {
    let (value, width) = match value {
        Value::U8(value) => (u64::from(*value), 8),
        Value::U16(value) => (u64::from(*value), 16),
        Value::U32(value) => (u64::from(*value), 32),
        Value::U64(value) => (*value, 64),
        Value::List(items) | Value::FixedSizeList(items) => return items.iter().find_map(|item| lost_unsigned(&item)),
        Value::Set(items) => return items.iter().find_map(lost_unsigned),
        Value::Struct(cells) => return cells.values().find_map(lost_unsigned),
        Value::Map { entries, .. } => return entries.iter().find_map(|(key, value)| lost_unsigned(key).or_else(|| lost_unsigned(value))),
        _ => return None,
    };
    beyond_signed(value, width).then_some((value, width))
}

fn unsigned_range(place: &str, value: u64, width: u32) -> Anomaly {
    Anomaly::from_code(crate::errors::UNSIGNED_RANGE,
        format!("{place} holds {value}, which is above the largest signed integer of {width} bits"))
}

#[cfg(test)]
#[test]
fn an_unsigned_parameter_is_refused_from_the_first_value_that_its_signed_type_lacks() {
    for (last, first, width) in [
        (Value::U8(i8::MAX as u8), Value::U8(1 << 7), 8), (Value::U16(i16::MAX as u16), Value::U16(1 << 15), 16),
        (Value::U32(i32::MAX as u32), Value::U32(1 << 31), 32), (Value::U64(i64::MAX as u64), Value::U64(1 << 63), 64),
    ] {
        let nested = |value: &Value| Value::list(vec![Value::Null, value.clone()]);
        validate_client_parameters(&[last.clone(), nested(&last), Value::I64(-1)]).unwrap();
        for refused in [first.clone(), nested(&first)] {
            let error = validate_client_parameters(&[last.clone(), refused]).unwrap_err();
            assert_eq!(error.code, crate::errors::UNSIGNED_RANGE);
            let message = error.message.unwrap();
            assert!(message.starts_with("Parameter 2 holds ") && message.contains(&(1_u64 << (width - 1)).to_string()), "{message}");
        }
    }
}
