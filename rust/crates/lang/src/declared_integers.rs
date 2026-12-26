//! The integers of a value in the types that a plan declares for them.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leg;

use leg::{Leg, integer_leg, preferred_leg, short_integer};
use rtdb_value::{
    error::Result, list_value::ListValue, logical::{ListKind, LogicalType}, numeric::{integer, integer_cell}, value::Value,
};

/// Whether a value of `ty` can hold an integer of a type shorter than BIGINT, itself or within.
pub fn has_short_integer(ty: &LogicalType) -> bool {
    match ty {
        LogicalType::Scalar(scalar) => short_integer(scalar),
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

/// A value already in the union stays unchanged. Otherwise select the widest
/// signed leg or the first leg of the same list or record form.
fn declared_leg<'a>(value: &Value, legs: impl Iterator<Item = &'a LogicalType>) -> Option<&'a LogicalType> {
    let own = value.logical_type();
    let mut best = Leg::Missing;
    for leg in legs {
        let candidate = match (&own, leg) {
            (a, b) if a == b => Leg::Exact,
            (LogicalType::Scalar(from), LogicalType::Scalar(to)) => integer_leg(from, to, leg),
            (LogicalType::List { kind: a, .. }, LogicalType::List { kind: b, .. }) if a == b => Leg::Shape(leg),
            (LogicalType::Struct(_), LogicalType::Struct(_)) => Leg::Shape(leg),
            _ => Leg::Missing,
        };
        best = preferred_leg(best, candidate);
        if matches!(best, Leg::Exact) { break; }
    }
    match best {
        Leg::Exact | Leg::Missing => None,
        Leg::Shape(leg) | Leg::Integer(_, leg) => Some(leg),
    }
}

#[cfg(test)]
#[test]
fn exact_membership_overrides_a_wider_fallback_in_any_union_order() {
    use rtdb_value::logical::ScalarType as S;
    let [small, medium, large, unsigned] = [S::I8, S::I16, S::I32, S::U64].map(LogicalType::Scalar);
    for legs in [[&small, &large, &unsigned], [&unsigned, &large, &small]] {
        assert_eq!(declared_leg(&Value::I64(127), legs.into_iter()), Some(&large));
        assert_eq!(declared_leg(&Value::I8(1), legs.into_iter()), None);
        assert_eq!(declared_leg(&Value::U32(1), legs.into_iter()), None);
    }
    assert_eq!(declared_leg(&Value::I16(1), [&large, &medium].into_iter()), None);
}
