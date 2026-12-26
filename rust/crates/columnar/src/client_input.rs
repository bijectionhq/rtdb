//! What is refused in a parameter or an Arrow batch of a client. A value checks its own local times, and Arrow checks
//! nothing.
//! `rtdb_value::coercion` judges each value, so every door refuses the same ones with the same code.

#[path = "client_input_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod client_input_step;

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field, Fields};
use rtdb_value::{coercion::{Entering, Refusal, Width, refusal}, error::{Anomaly, Result}, logical::{LogicalType, TimeUnit}, value::Value};

use crate::{ArrowCell, from_field, leg_name, decimal::check_leaf_cells, raw_cell::{self, Raw}, read_check::{check_periods, holds_period}};
use rtdb_value::{column_type::ColumnKind, scalar_table::is_judged};

/// Refuses an Arrow batch that holds a decimal of more digits than its type declares, an unsigned integer above the largest
/// signed integer of its width, a local time outside the calendar, or a period that does not start before it ends, and a union
/// whose leg has the name of another type of the union. Every entry that takes an Arrow batch of a client for SQL calls it.
pub fn validate_client_columns<'a>(fields: &Fields, columns: impl IntoIterator<Item = &'a ArrayRef>) -> Result<()> {
    fields.iter().zip(columns).enumerate().try_for_each(|(index, (field, column))| {
        own_leg_names(field)?;
        crate::validate_projected_decimals(field, column.as_ref())?;
        if holds_period(field) { (0..column.len()).try_for_each(|row| check_periods(ArrowCell { field, array: column.as_ref(), row }))?; }
        check_leaf_cells(field, column.as_ref(), can_be_refused, &|cell| match entering_cell(cell).and_then(judged) {
            Some(refused) => Err(refused.at(&format!("Column {} (\"{}\")", index + 1, field.name()))),
            None => Ok(()),
        })
    })
}

/// Refuses a union that has a leg under the name of another of its types. A cell is read with the type that its leg is named
/// after, so the digits of a DECIMAL(10,2) in a leg that is named after a DECIMAL(10,4) would lose two places.
fn own_leg_names(field: &Field) -> Result<()> {
    match field.data_type() {
        DataType::Union(legs, _) => {
            let types = from_field(field)?.legs();
            for (_, leg) in legs.iter() {
                own_leg_names(leg)?;
                check_leg(field, leg, types.iter())?;
            }
            Ok(())
        }
        DataType::Struct(fields) => fields.iter().try_for_each(|field| own_leg_names(field)),
        DataType::List(field) | DataType::FixedSizeList(field, _) | DataType::Map(field, _) | DataType::RunEndEncoded(_, field) =>
            own_leg_names(field),
        _ => Ok(()),
    }
}

// A reader takes the first type of the name, including shared names such as `struct`.
fn check_leg<'a>(field: &Field, leg: &Field, mut types: impl Iterator<Item = &'a LogicalType>) -> Result<()> {
    let own = from_field(leg)?.legs();
    let read = types.find(|ty| client_input_step::matches_name(leg_name(ty).map(|name| name == *leg.name())));
    let selected = read.map(|ty| (ty, own.contains(ty)));
    if let Some(other) = client_input_step::conflicting_leg(selected) {
        let own = own.iter().filter(|ty| client_input_step::list_type(**ty == LogicalType::Null))
            .map(leg_name).collect::<Result<Vec<_>>>()?.join(", ");
        return Err(Anomaly::from_code(crate::errors::INVALID_UNION_LAYOUT, format!(
            "Union leg \"{}\" of field \"{}\" holds {own}, but it has the name of the type {other:?} of another leg", leg.name(), field.name())));
    }
    Ok(())
}

/// Refuses a parameter of an SQL or XTQL statement that holds an unsigned integer above the largest signed integer of its
/// width.
pub fn validate_client_parameters(parameters: &[Value]) -> Result<()> {
    parameters.iter().enumerate().try_for_each(|(index, parameter)| match first_refused(parameter) {
        Some(refused) => Err(refused.at(&format!("Parameter {}", index + 1))),
        None => Ok(()),
    })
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

fn judged(entering: Entering) -> Option<Refused> {
    let (entering, why) = client_input_step::with_cause(entering, refusal(entering))?;
    Some(Refused { entering, why })
}

fn can_be_refused(data_type: &DataType) -> bool {
    ColumnKind::of(data_type).is_some_and(is_judged)
}

fn entering_cell(ArrowCell { array, row, .. }: ArrowCell<'_>) -> Option<Entering> {
    let (kind, raw) = client_input_step::read_cell(raw_cell::read(array, row))?;
    let raw = client_input_step::judged_cell(is_judged(kind), raw)?;
    let width = match raw {
        Raw::U8(_) => Width::W8,
        Raw::U16(_) => Width::W16,
        Raw::U32(_) => Width::W32,
        Raw::U64(_) => Width::W64,
        Raw::Count64(ticks) => return Some(Entering::LocalTime { ticks, unit: TimeUnit::Second }),
        _ => return None,
    };
    let (value, width) = client_input_step::unsigned_cell(raw.unsigned(), width)?;
    Some(Entering::Unsigned { value, width })
}

/// The first refused part of `value`.
fn first_refused(value: &Value) -> Option<Refused> {
    let entering = match value {
        Value::U8(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W8 },
        Value::U16(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W16 },
        Value::U32(value) => Entering::Unsigned { value: u64::from(*value), width: Width::W32 },
        Value::U64(value) => Entering::Unsigned { value: *value, width: Width::W64 },
        _ => return nested_refusal(value),
    };
    judged(entering)
}

fn nested_refusal(value: &Value) -> Option<Refused> {
    match value {
        Value::List(items) | Value::FixedSizeList(items) => items.iter().find_map(|item| first_refused(&item)),
        Value::Set(items) => items.iter().find_map(first_refused),
        Value::Struct(cells) => cells.values().find_map(first_refused),
        Value::Map { entries, .. } => entries.iter()
            .find_map(|(key, value)| first_refused(key).or_else(|| first_refused(value))),
        _ => None,
    }
}

#[cfg(test)]
#[test]
fn a_local_time_outside_the_calendar_is_refused_at_every_door() {
    use std::sync::Arc;
    use arrow_array::{TimestampSecondArray, StructArray};
    use rtdb_value::{coercion::{GREATEST_LOCAL_SECOND, LEAST_LOCAL_SECOND}, errors::INVALID_DATE};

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
        assert_eq!(columns(held, None), [Ok(()), Ok(())]);
        Value::timestamp(held, TimeUnit::Second, None).unwrap();
    }
    for outside in [i64::MIN, LEAST_LOCAL_SECOND - 1, GREATEST_LOCAL_SECOND + 1, i64::MAX] {
        // A cell and a list that are read from Arrow pass the judge of the value.
        let cells: ArrayRef = Arc::new(TimestampSecondArray::from(vec![None, Some(outside)]));
        let item = Arc::new(Field::new("item", cells.data_type().clone(), true));
        assert_eq!(crate::read_value(&item, cells.as_ref(), 0).unwrap(), Value::Null);
        assert_eq!(crate::read_value(&item, cells.as_ref(), 1).unwrap_err().code, INVALID_DATE);
        let list = arrow_array::ListArray::new(Arc::clone(&item), arrow_buffer::OffsetBuffer::from_lengths([2]), Arc::clone(&cells), None);
        let field = Field::new("list", arrow_array::Array::data_type(&list).clone(), true);
        assert_eq!(crate::read_value(&field, &list, 0).unwrap_err().code, INVALID_DATE);
        assert_eq!(rtdb_value::list_value::ListValue::from_scalar_arrow(item, cells).unwrap_err().code, INVALID_DATE);
        assert_eq!(columns(outside, None), [Err(INVALID_DATE), Err(INVALID_DATE)]);
        assert_eq!(Value::timestamp(outside, TimeUnit::Second, None).unwrap_err().code, INVALID_DATE);
    }
    assert_eq!(columns(i64::MAX, Some("UTC")), [Ok(()), Ok(())]);
}

/// The digits 123 of 1.23 were read as 0.0123, and a local time as an instant. (Unrun.)
#[cfg(test)]
#[test]
fn a_leg_under_the_name_of_another_type_is_refused() {
    use std::sync::Arc;
    use arrow_array::{Decimal128Array, ListArray, TimestampMicrosecondArray, UnionArray};
    use arrow_schema::{TimeUnit as Unit, UnionFields};

    let decimals = |scale| -> ArrayRef { Arc::new(Decimal128Array::from(vec![123]).with_precision_and_scale(10, scale).unwrap()) };
    let times = |zone: Option<&str>| -> ArrayRef { Arc::new(TimestampMicrosecondArray::from(vec![5]).with_timezone_opt(zone)) };
    let decimal = |scale| DataType::Decimal128(10, scale);
    let time = |zone: Option<&str>| DataType::Timestamp(Unit::Microsecond, zone.map(Into::into));
    for (names, types, columns, sound) in [
        (["decimal-10-2-128", "decimal-10-4-128"], [decimal(2), decimal(4)], [decimals(2), decimals(4)], true),
        (["a", "b"], [decimal(2), decimal(4)], [decimals(2), decimals(4)], true),
        (["decimal-10-4-128", "b"], [decimal(2), decimal(4)], [decimals(2), decimals(4)], false),
        (["timestamp-tz-micro-utc", "b"], [time(None), time(Some("UTC"))], [times(None), times(Some("UTC"))], false),
        (["timestamp-local-micro", "b"], [time(None), time(Some("UTC"))], [times(None), times(Some("UTC"))], true),
    ] {
        let [first, second] = names;
        let [one, two] = types;
        let legs = UnionFields::try_new([0, 1], [Field::new(first, one, false), Field::new(second, two, false)]).unwrap();
        let union: ArrayRef = Arc::new(UnionArray::try_new(legs, vec![0_i8, 1].into(), Some(vec![0_i32, 0].into()), columns.to_vec()).unwrap());
        let item = Arc::new(Field::new("item", union.data_type().clone(), false));
        let list: ArrayRef = Arc::new(ListArray::new(Arc::clone(&item), arrow_buffer::OffsetBuffer::from_lengths([2]), Arc::clone(&union), None));
        for column in [union, list] {
            let field = Field::new("c", column.data_type().clone(), false);
            let refused = validate_client_columns(&Fields::from(vec![field.clone()]), [&column]).err().map(|error| error.code);
            assert_eq!(refused, (!sound).then_some(crate::errors::INVALID_UNION_LAYOUT), "{names:?}");
            assert_eq!(crate::read_value(&field, column.as_ref(), 0).is_ok(), sound, "{names:?}");
        }
    }
}

/// Every struct has the leg name `struct`, and every list `list`. (Unrun.)
#[cfg(test)]
#[test]
fn a_struct_leg_beside_another_struct_is_refused_only_where_it_would_be_read_as_that_one() {
    use std::sync::Arc;
    use arrow_array::{Int64Array, ListArray, StringArray, StructArray, UnionArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::UnionFields;

    let integers: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let texts: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
    let record = |name: &str, cells: &ArrayRef| -> ArrayRef {
        Arc::new(StructArray::from(vec![(Arc::new(Field::new(name, cells.data_type().clone(), false)), Arc::clone(cells))]))
    };
    let list = |cells: &ArrayRef| -> ArrayRef {
        Arc::new(ListArray::new(Arc::new(Field::new("item", cells.data_type().clone(), false)), OffsetBuffer::from_lengths([1]), Arc::clone(cells), None))
    };
    for (name, columns) in [("struct", [record("a", &integers), record("x", &texts)]), ("list", [list(&integers), list(&texts)])] {
        for (names, sound) in [([name, "b"], true), (["b", name], false), ([name, name], false)] {
            let legs = names.iter().zip(&columns).map(|(name, column)| Field::new(*name, column.data_type().clone(), false));
            let legs = UnionFields::try_new([0, 1], legs).unwrap();
            let union: ArrayRef = Arc::new(UnionArray::try_new(legs, vec![0_i8, 1].into(), Some(vec![0_i32, 0].into()), columns.to_vec()).unwrap());
            let field = Field::new("c", union.data_type().clone(), false);
            let refused = validate_client_columns(&Fields::from(vec![field]), [&union]).err().map(|error| error.code);
            assert_eq!(refused, (!sound).then_some(crate::errors::INVALID_UNION_LAYOUT), "{names:?}");
        }
    }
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
