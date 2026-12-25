//! The integers of a value in the types that a plan declares for them.

use rtdb_value::{
    error::Result, list_value::ListValue, logical::{ListKind, LogicalType, ScalarType}, numeric::{integer, integer_cell}, value::Value,
};

/// Whether a value of `ty` can hold an integer of a type shorter than BIGINT, itself or within.
pub fn has_short_integer(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(scalar) => matches!(scalar, ScalarType::I8 | ScalarType::I16 | ScalarType::I32),
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } | LogicalType::List { element: inner, .. } =>
            has_short_integer(inner),
        LogicalType::Struct(fields) => fields.values().any(has_short_integer),
        LogicalType::Union(legs) => legs.iter().any(has_short_integer),
        LogicalType::Nothing | LogicalType::Null => false,
    }
}

/// `value` with each integer in the type that `declared` gives it, in a list, a map or a record too. Arithmetic can widen a row
/// past the declared integer type, and what that type does not hold is an overflow. A value of no declared type stays as it
/// is, and the writer of the column refuses it. `fund` pays for the members of a list that is written anew.
/// Two members of a set that differed only in their type are one afterwards.
pub fn with_declared_integers(value: Value, declared: &LogicalType, fund: &mut dyn FnMut(usize) -> Result<()>) -> Result<Value> {
    let leg = match declared {
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => return with_declared_integers(value, inner, fund),
        LogicalType::Union(legs) => match declared_leg(&value, legs.iter()) {
            Some(leg) => leg,
            None => return Ok(value),
        },
        leg => leg,
    };
    if !has_short_integer(leg) { return Ok(value); }
    let mut listed = |values: ListValue, element: &LogicalType| -> Result<ListValue> {
        if values.element_type() == *element { return Ok(values); }
        fund(values.len().checked_mul(std::mem::size_of::<Value>()).ok_or_else(rtdb_columnar::size_error)?)?;
        Ok(values.into_values().into_iter().map(|value| with_declared_integers(value, element, fund)).collect::<Result<Vec<_>>>()?.into())
    };
    Ok(match (leg, value) {
        (LogicalType::Scalar(scalar), value) => match integer(&value) {
            Some(number) if crate::is_signed_integer(&value.logical_type()) => integer_cell(number, scalar)?.into_value(),
            _ => value,
        },
        (LogicalType::List { kind: ListKind::List, element }, Value::List(values)) => Value::List(listed(values, element)?),
        (LogicalType::List { kind: ListKind::FixedSizeList(_), element }, Value::FixedSizeList(values)) => Value::FixedSizeList(listed(values, element)?),
        (LogicalType::List { kind: ListKind::Set, element }, Value::Set(values)) =>
            Value::set(values.into_iter().map(|value| with_declared_integers(value, element, fund)).collect::<Result<_>>()?),
        (LogicalType::List { kind: ListKind::Map { .. }, element }, Value::Map { entries, sorted }) => {
            let LogicalType::Struct(fields) = element.as_ref() else { return Ok(Value::Map { entries, sorted }); };
            let mut typed = |name: &str, value| match fields.get(name) {
                Some(ty) => with_declared_integers(value, ty, fund),
                None => Ok(value),
            };
            let entries = entries.into_iter().map(|(key, value)| Ok((typed("key", key)?, typed("value", value)?))).collect::<Result<_>>()?;
            Value::Map { entries, sorted }
        }
        (LogicalType::Struct(types), Value::Struct(fields)) => Value::Struct(fields.into_iter().map(|(name, value)| {
            let value = match types.get(&name) {
                Some(ty) => with_declared_integers(value, ty, fund)?,
                None => value,
            };
            Ok((name, value))
        }).collect::<Result<_>>()?),
        (_, value) => value,
    })
}

/// The leg of a union that `value` is written in: the widest integer type for an integer, and for a list, a map or a record the
/// leg of its form.
fn declared_leg<'a>(value: &Value, legs: impl Iterator<Item = &'a LogicalType> + Clone) -> Option<&'a LogicalType> {
    let own = value.logical_type();
    if legs.clone().any(|leg| *leg == own) { return None; }
    match &own {
        own if crate::is_signed_integer(own) => [ScalarType::I64, ScalarType::I32, ScalarType::I16, ScalarType::I8].into_iter()
            .find_map(|scalar| legs.clone().find(|leg| **leg == LogicalType::Scalar(scalar.clone()))),
        LogicalType::List { kind, .. } => legs.clone().find(|leg| matches!(leg, LogicalType::List { kind: other, .. } if other == kind)),
        LogicalType::Struct(_) => legs.clone().find(|leg| matches!(leg, LogicalType::Struct(_))),
        _ => None,
    }
}
