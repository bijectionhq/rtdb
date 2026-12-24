//! What is refused in a parameter, a cell or an Arrow batch of a client. Neither Arrow nor the value checks it.
//! `rtdb_value::coercion` judges each value, so every door refuses the same ones with the same code.

use arrow_array::{ArrayRef, cast::AsArray, types::{TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type}};
use arrow_schema::{DataType, Fields, TimeUnit as ArrowTimeUnit};
use rtdb_value::{coercion::{Entering, Refusal, Width, refusal}, error::{Anomaly, Result}, logical::TimeUnit, value::Value};

use crate::{ArrowCell, decimal::check_leaf_cells};

/// Refuses an Arrow batch that holds a decimal of more digits than its type declares, an unsigned integer above the largest
/// signed integer of its width, or a local time outside the calendar. Every entry that takes an Arrow batch of a client for
/// SQL calls it.
pub fn validate_client_columns<'a>(fields: &Fields, columns: impl IntoIterator<Item = &'a ArrayRef>) -> Result<()> {
    fields.iter().zip(columns).enumerate().try_for_each(|(index, (field, column))| {
        crate::validate_projected_decimals(field, column.as_ref())?;
        check_leaf_cells(field, column.as_ref(), can_be_refused, &|cell| match entering_cell(cell).and_then(judged) {
            Some(refused) => Err(refused.at(&format!("Column {} (\"{}\")", index + 1, field.name()))),
            None => Ok(()),
        })
    })
}

/// Refuses a parameter of an SQL or XTQL statement that holds an unsigned integer above the largest signed integer of its
/// width, or a local time outside the calendar.
pub fn validate_client_parameters(parameters: &[Value]) -> Result<()> {
    parameters.iter().enumerate().try_for_each(|(index, parameter)| match first_refused(parameter, &|_| true) {
        Some(refused) => Err(refused.at(&format!("Parameter {}", index + 1))),
        None => Ok(()),
    })
}

/// Refuses a local time outside the calendar in a cell or literal of a native request. Such a request keeps an unsigned
/// integer of any size, so only the times are judged.
pub fn validate_local_times(value: &Value) -> Result<()> {
    match first_refused(value, &|entering| matches!(entering, Entering::LocalTime { .. })) {
        Some(refused) => Err(refused.at("The value")),
        None => Ok(()),
    }
}

struct Refused { entering: Entering, why: Refusal }

impl Refused {
    fn at(&self, place: &str) -> Anomaly {
        Anomaly::from_code(self.why.code(), match self.entering {
            Entering::Unsigned { value, width } => {
                let bits = match width { Width::W8 => 8, Width::W16 => 16, Width::W32 => 32, Width::W64 => 64 };
                format!("{place} holds {value}, which is above the largest signed integer of {bits} bits")
            }
            Entering::Integer { value, .. } => format!("{place} holds {value}, which its type cannot hold"),
            Entering::LocalTime { ticks, .. } =>
                format!("{place} holds a local time {ticks} seconds from 1970, which is outside the ISO proleptic Gregorian calendar"),
        })
    }
}

fn judged(entering: Entering) -> Option<Refused> { refusal(entering).map(|why| Refused { entering, why }) }

/// Only a count of seconds can leave the calendar.
fn can_be_refused(data_type: &DataType) -> bool {
    data_type.is_unsigned_integer() || matches!(data_type, DataType::Timestamp(ArrowTimeUnit::Second, None))
}

fn entering_cell(ArrowCell { array, row, .. }: ArrowCell<'_>) -> Option<Entering> {
    Some(match array.data_type() {
        DataType::UInt8 => Entering::Unsigned { value: array.as_primitive::<UInt8Type>().value(row).into(), width: Width::W8 },
        DataType::UInt16 => Entering::Unsigned { value: array.as_primitive::<UInt16Type>().value(row).into(), width: Width::W16 },
        DataType::UInt32 => Entering::Unsigned { value: array.as_primitive::<UInt32Type>().value(row).into(), width: Width::W32 },
        DataType::UInt64 => Entering::Unsigned { value: array.as_primitive::<UInt64Type>().value(row), width: Width::W64 },
        DataType::Timestamp(ArrowTimeUnit::Second, None) =>
            Entering::LocalTime { ticks: array.as_primitive::<TimestampSecondType>().value(row), unit: TimeUnit::Second },
        _ => return None,
    })
}

/// The first refused part of `value`, among the parts that `asked` names.
fn first_refused(value: &Value, asked: &impl Fn(Entering) -> bool) -> Option<Refused> {
    let entering = match value {
        Value::U8(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W8 },
        Value::U16(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W16 },
        Value::U32(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W32 },
        Value::U64(value) => Entering::Unsigned { value: *value, width: Width::W64 },
        Value::Timestamp { value, unit, timezone: None } => Entering::LocalTime { ticks: *value, unit: *unit },
        Value::List(items) | Value::FixedSizeList(items) => return items.iter().find_map(|item| first_refused(&item, asked)),
        Value::Set(items) => return items.iter().find_map(|item| first_refused(item, asked)),
        Value::Struct(cells) => return cells.values().find_map(|cell| first_refused(cell, asked)),
        Value::Map { entries, .. } => return entries.iter()
            .find_map(|(key, value)| first_refused(key, asked).or_else(|| first_refused(value, asked))),
        _ => return None,
    };
    if asked(entering) { judged(entering) } else { None }
}

#[cfg(test)]
#[test]
fn a_local_time_outside_the_calendar_is_refused_at_every_door() {
    use std::sync::Arc;
    use arrow_array::{TimestampSecondArray, StructArray};
    use arrow_schema::Field;
    use rtdb_value::{coercion::{GREATEST_LOCAL_SECOND, LEAST_LOCAL_SECOND}, errors::INVALID_DATE};

    let local = |value| Value::Timestamp { value, unit: TimeUnit::Second, timezone: None };
    let zoned = Value::Timestamp { value: i64::MAX, unit: TimeUnit::Second, timezone: Some("UTC".into()) };
    let columns = |ticks: i64, zone: Option<&str>| {
        let cells: ArrayRef = Arc::new(TimestampSecondArray::from(vec![None, Some(ticks)]).with_timezone_opt(zone));
        let leaf = Arc::new(Field::new("at", cells.data_type().clone(), true));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(Arc::clone(&leaf), Arc::clone(&cells))]));
        [cells, nested].map(|column| {
            let fields = Fields::from(vec![Field::new("c", column.data_type().clone(), true)]);
            validate_client_columns(&fields, [&column]).map_err(|error| error.code)
        })
    };
    for held in [LEAST_LOCAL_SECOND, 0, GREATEST_LOCAL_SECOND] {
        validate_client_parameters(&[local(held)]).unwrap();
        validate_local_times(&local(held)).unwrap();
        assert_eq!(columns(held, None), [Ok(()), Ok(())]);
        Value::timestamp(held, TimeUnit::Second, None).unwrap();
    }
    for outside in [i64::MIN, LEAST_LOCAL_SECOND - 1, GREATEST_LOCAL_SECOND + 1, i64::MAX] {
        for value in [local(outside), Value::list(vec![Value::Null, local(outside)])] {
            assert_eq!(validate_client_parameters(std::slice::from_ref(&value)).unwrap_err().code, INVALID_DATE);
            assert_eq!(validate_local_times(&value).unwrap_err().code, INVALID_DATE);
        }
        assert_eq!(columns(outside, None), [Err(INVALID_DATE), Err(INVALID_DATE)]);
        assert_eq!(Value::timestamp(outside, TimeUnit::Second, None).unwrap_err().code, INVALID_DATE);
    }
    validate_client_parameters(std::slice::from_ref(&zoned)).unwrap();
    validate_local_times(&zoned).unwrap();
    assert_eq!(columns(i64::MAX, Some("UTC")), [Ok(()), Ok(())]);
    // A native request keeps an unsigned integer of any size.
    validate_local_times(&Value::U64(u64::MAX)).unwrap();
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
