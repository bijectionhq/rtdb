use rtdb_storage_encoding::calendar_value::CalendarValue;
use {rtdb_storage_encoding::value::Value, rtdb_value::error::Result};
use crate::raw_cell::raw_cell_step;

pub use rtdb_storage_encoding::logical::execution_type;

/// Admits a domain value to execution in place, preserving allocations and integer bits.
/// Apply at external-vector or parameter boundaries; execution-owned unsigned identities are not domain values.
/// Calendar objects are first narrowed by the vector object writer's storage rules.
pub fn admit_execution_value(value: &mut Value) -> Result<()> {
    match value {
        Value::List(values) | Value::FixedSizeList(values) => admit_list(values)?,
        Value::Set(values) => values.iter_mut().try_for_each(admit_execution_value)?,
        Value::Struct(fields) => fields.values_mut().try_for_each(admit_execution_value)?,
        Value::Map { entries, .. } => entries.iter_mut().try_for_each(admit_entry)?,
        scalar => admit_execution_scalar(scalar)?,
    }
    Ok(())
}

fn admit_entry((key, value): &mut (Value, Value)) -> Result<()> {
    admit_execution_value(key)?;
    admit_execution_value(value)
}

fn admit_list(values: &mut rtdb_storage_encoding::list_value::ListValue) -> Result<()> {
    if let Some(values) = values.values_mut() {
        values.iter_mut().try_for_each(admit_execution_value)?;
    } else {
        values.admit_signed();
    }
    Ok(())
}

fn admit_execution_scalar(value: &mut Value) -> Result<()> {
    if let Value::Date(date) = value {
        *value = date.object_value()?;
    } else {
        admit_integer(value);
    }
    Ok(())
}

fn admit_integer(value: &mut Value) {
    match value {
        Value::U8(raw) => *value = Value::I8(raw_cell_step::signed_byte(*raw)),
        Value::U16(raw) => *value = Value::I16(raw_cell_step::signed_short(*raw)),
        Value::U32(raw) => *value = Value::I32(raw_cell_step::signed_word(*raw)),
        Value::U64(raw) => *value = Value::I64(raw_cell_step::signed_long(*raw)),
        _ => (),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Raw;

    #[test]
    fn a_map_opens_the_same_bits_at_each_declared_width_once() {
        let mut map = Value::Map {
            entries: vec![
                (Value::U8(128), Value::U16(128)),
                (Value::U16(32768), Value::U32(32768)),
                (Value::U32(1 << 31), Value::U64(1 << 31)),
            ],
            sorted: false,
        };
        let expected = Value::Map {
            entries: vec![
                (Value::I8(i8::MIN), Value::I16(128)),
                (Value::I16(i16::MIN), Value::I32(32768)),
                (Value::I32(i32::MIN), Value::I64(1 << 31)),
            ],
            sorted: false,
        };
        admit_execution_value(&mut map).unwrap();
        assert_eq!(map, expected);
        admit_execution_value(&mut map).unwrap();
        assert_eq!(map, expected);
    }

    #[test]
    fn execution_and_raw_cells_agree_at_each_sign_boundary() {
        for (mut value, raw, expected, signed) in [
            (Value::U8(127), Raw::U8(127), Value::I8(127), 127i64),
            (Value::U8(128), Raw::U8(128), Value::I8(i8::MIN), -128),
            (Value::U16(1 << 15), Raw::U16(1 << 15), Value::I16(i16::MIN), -32768),
            (Value::U32(1 << 31), Raw::U32(1 << 31), Value::I32(i32::MIN), -2147483648),
            (Value::U64(1 << 63), Raw::U64(1 << 63), Value::I64(i64::MIN), i64::MIN),
            (Value::U64(u64::MAX), Raw::U64(u64::MAX), Value::I64(-1), -1),
        ] {
            admit_execution_value(&mut value).unwrap();
            assert!(value.is_same(&expected));
            assert_eq!(raw.signed(), Some(signed));
        }
    }
}
