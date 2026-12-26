use rtdb_value::calendar_value::CalendarValue;
use arrow_array::Array;
use arrow_schema::Field;
use rtdb_value::{logical::LogicalType, error::Result, value::Value};
use crate::raw_cell::raw_cell_step;

/// Returns the opened-vector type, reinterpreting unsigned integer storage at its signed width.
/// Child layouts and nullability are retained; union legs that become equal are joined.
pub fn execution_type(physical: &LogicalType) -> LogicalType {
    use LogicalType as T;
    match physical {
        T::Scalar(scalar) => match rtdb_value::scalar_table::signed_type(scalar) {
            Some(signed) => T::Scalar(signed),
            None => physical.clone(),
        },
        T::Maybe(value) => execution_type(value).maybe(),
        T::RunEndEncoded { width, value } => T::RunEndEncoded { width: *width, value: Box::new(execution_type(value)) },
        T::List { kind, element } => T::List { kind: kind.clone(), element: Box::new(execution_type(element)) },
        T::Struct(fields) => T::Struct(fields.iter().map(|(name, ty)| (name.clone(), execution_type(ty))).collect()),
        T::Union(legs) => T::join_all(&legs.iter().map(execution_type).collect::<Vec<_>>()),
        T::Nothing | T::Null => physical.clone(),
    }
}

/// Reads an execution type from a validated native Arrow field without changing its physical metadata.
pub fn execution_field_type(field: &Field) -> Result<LogicalType> { Ok(execution_type(&crate::from_field(field)?)) }

/// Admits a domain value to execution in place, preserving allocations and integer bits.
/// Apply at external-vector or parameter boundaries; execution-owned unsigned identities are not domain values.
/// Calendar objects are first narrowed by the vector object writer's storage rules.
pub fn admit_execution_value(value: &mut Value) -> Result<()> {
    match value {
        Value::List(values) | Value::FixedSizeList(values) => {
            if let Some(values) = values.values_mut() {
                values.iter_mut().try_for_each(admit_execution_value)?;
            } else {
                values.admit_signed();
            }
        }
        Value::Set(values) => values.iter_mut().try_for_each(admit_execution_value)?,
        Value::Struct(fields) => fields.values_mut().try_for_each(admit_execution_value)?,
        Value::Map { entries, .. } => for (key, value) in entries { admit_execution_value(key)?; admit_execution_value(value)?; },
        scalar => admit_execution_scalar(scalar)?,
    }
    Ok(())
}

fn admit_execution_scalar(value: &mut Value) -> Result<()> {
    match value {
        Value::Date(date) => *value = date.object_value()?,
        Value::U8(raw) => *value = Value::I8(raw_cell_step::signed_byte(*raw)),
        Value::U16(raw) => *value = Value::I16(raw_cell_step::signed_short(*raw)),
        Value::U32(raw) => *value = Value::I32(raw_cell_step::signed_word(*raw)),
        Value::U64(raw) => *value = Value::I64(raw_cell_step::signed_long(*raw)),
        _ => (),
    }
    Ok(())
}

/// Decodes one domain cell with opened-vector semantics; raw `read_value` remains lossless.
/// The caller reserves the same decoding bound required by `read_value` before calling.
/// `read_execution_value` for a caller that has derived `logical` from `field` once, for many cells of the column.
pub fn read_execution_value_as(logical: &LogicalType, field: &Field, array: &dyn Array, index: usize) -> Result<Value> {
    let mut value = crate::read_value_as(logical, field, array, index)?;
    admit_execution_value(&mut value)?;
    Ok(value)
}

pub fn read_execution_value(field: &Field, array: &dyn Array, index: usize) -> Result<Value> {
    let mut value = crate::read_value(field, array, index)?;
    admit_execution_value(&mut value)?;
    Ok(value)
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
