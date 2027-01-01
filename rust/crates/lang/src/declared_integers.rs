//! The integers of a value in the types that a plan declares for them.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leg;

use leg::{Leg, Members, Restored, integer_leg, members, preferred_leg, restore, rewrite_leg, short_integer};
use {rtdb_value::error::Result, rtdb_storage_encoding::{list_value::ListValue, logical::{ListKind, LogicalType}, value::Value}};

/// Whether a value of `ty` can hold an integer of a type shorter than BIGINT, itself or within.
pub fn has_short_integer(ty: &LogicalType) -> bool {
    match unwrapped(ty) {
        LogicalType::Scalar(scalar) => short_integer(scalar),
        LogicalType::List { element, .. } => has_short_integer(element),
        LogicalType::Struct(fields) => any_short(fields.values()),
        LogicalType::Union(legs) => any_short(legs.iter()),
        _ => false,
    }
}

fn unwrapped(ty: &LogicalType) -> &LogicalType {
    match ty {
        LogicalType::Maybe(inner) | LogicalType::RunEndEncoded { value: inner, .. } => unwrapped(inner),
        _ => ty,
    }
}

/// `value` with each integer in the type that `declared` gives it, in a list, a map or a record too. Arithmetic can widen a row
/// past the declared integer type, and what that type does not hold is an overflow. A value of no declared type stays as it
/// is, and the writer of the column refuses it. `fund` pays for the members of a list that is written anew.
/// Two members of a set that differed only in their type are one afterwards.
pub fn with_declared_integers(value: Value, declared: &LogicalType, fund: &mut dyn FnMut(usize) -> Result<()>) -> Result<Value> {
    let leg = match unwrapped(declared) {
        LogicalType::Union(legs) => match declared_leg(&value, legs.iter()) {
            Some(leg) => leg,
            None => return Ok(value),
        },
        leg => leg,
    };
    if !has_short_integer(leg) { return Ok(value); }
    rewrite_value(leg, value, fund)
}

fn listed(values: ListValue, element: &LogicalType, fund: &mut dyn FnMut(usize) -> Result<()>) -> Result<ListValue> {
    let plan = members(values.element_type() == *element, values.len(), size_of::<Value>(), values);
    let values = match plan.ok_or_else(rtdb_columnar::size_error)? {
        Members::Keep(values) => return Ok(values),
        Members::Rebuild { values, bytes } => {
            fund(bytes)?;
            values
        }
    };
    Ok(values.into_values().into_iter().map(|value| with_declared_integers(value, element, fund)).collect::<Result<Vec<_>>>()?.into())
}

fn declared_member(value: Value, ty: Option<&LogicalType>, fund: &mut dyn FnMut(usize) -> Result<()>) -> Result<Value> {
    match ty {
        Some(ty) => with_declared_integers(value, ty, fund),
        None => Ok(value),
    }
}

fn typed_map(
    entries: Vec<(Value, Value)>, sorted: bool, element: &LogicalType, fund: &mut dyn FnMut(usize) -> Result<()>,
) -> Result<Value> {
    let LogicalType::Struct(fields) = element else { return Ok(Value::Map { entries, sorted }); };
    let entries = entries.into_iter().map(|(key, value)| Ok((
        declared_member(key, fields.get("key"), fund)?,
        declared_member(value, fields.get("value"), fund)?,
    ))).collect::<Result<_>>()?;
    Ok(Value::Map { entries, sorted })
}

fn declared_scalar(value: Value, scalar: &rtdb_storage_encoding::logical::ScalarType) -> Result<Value> {
    Ok(match restore(value.held(), scalar)? {
        Restored::Keep => value,
        Restored::I8(number) => Value::I8(number),
        Restored::I16(number) => Value::I16(number),
        Restored::I32(number) => Value::I32(number),
    })
}

fn rewrite_value(leg: &LogicalType, value: Value, fund: &mut dyn FnMut(usize) -> Result<()>) -> Result<Value> {
    match (leg, value) {
        (LogicalType::Scalar(scalar), value) => declared_scalar(value, scalar),
        (LogicalType::List { kind, element }, value) => rewrite_list(kind, element, value, fund),
        (LogicalType::Struct(types), Value::Struct(fields)) => Ok(Value::Struct(fields.into_iter().map(|(name, value)| {
            let value = declared_member(value, types.get(&name), fund)?;
            Ok((name, value))
        }).collect::<Result<_>>()?)),
        (_, value) => Ok(value),
    }
}

fn candidate_leg<'a>(own: &LogicalType, leg: &'a LogicalType) -> Leg<&'a LogicalType> {
    if own == leg { return Leg::Exact; }
    match (own, leg) {
        (LogicalType::Scalar(from), LogicalType::Scalar(to)) => integer_leg(from, to, leg),
        (LogicalType::List { kind: a, .. }, LogicalType::List { kind: b, .. }) => leg::list_leg_step(a == b, leg),
        (LogicalType::Struct(_), LogicalType::Struct(_)) => Leg::Shape(leg),
        _ => Leg::Missing,
    }
}

/// A value already in the union stays unchanged. Otherwise select the widest
/// signed leg or the first leg of the same list or record form.
fn declared_leg<'a>(value: &Value, legs: impl Iterator<Item = &'a LogicalType>) -> Option<&'a LogicalType> {
    let own = value.logical_type();
    let mut best = Leg::Missing;
    for leg in legs {
        best = preferred_leg(best, candidate_leg(&own, leg));
        if matches!(best, Leg::Exact) { break; }
    }
    rewrite_leg(best)
}

#[cfg(test)]
#[test]
fn exact_membership_overrides_a_wider_fallback_in_any_union_order() {
    use rtdb_storage_encoding::logical::ScalarType as S;
    let [small, medium, large, unsigned] = [S::I8, S::I16, S::I32, S::U64].map(LogicalType::Scalar);
    for legs in [[&small, &large, &unsigned], [&unsigned, &large, &small]] {
        assert_eq!(declared_leg(&Value::I64(127), legs.into_iter()), Some(&large));
        assert_eq!(declared_leg(&Value::I8(1), legs.into_iter()), None);
        assert_eq!(declared_leg(&Value::U32(1), legs.into_iter()), None);
    }
    assert_eq!(declared_leg(&Value::I16(1), [&large, &medium].into_iter()), None);
}

#[cfg(test)]
#[test]
fn narrow_members_are_funded_once_and_refuse_before_a_truncated_write() {
    use rtdb_storage_encoding::logical::{RunEndWidth, ScalarType};
    let narrow = LogicalType::Scalar(ScalarType::I8);
    let ty = LogicalType::RunEndEncoded { width: RunEndWidth::I16, value: Box::new(LogicalType::list(narrow.clone()).maybe()) };
    let input = Value::list(vec![Value::I64(-128), Value::I64(127)]);
    let expected = Value::list(vec![Value::I8(-128), Value::I8(127)]);
    let mut charges = vec![];
    let mut fund = |bytes| { charges.push(bytes); Ok(()) };
    assert_eq!(with_declared_integers(input, &ty, &mut fund), Ok(expected.clone()));
    assert_eq!(with_declared_integers(expected.clone(), &ty, &mut fund), Ok(expected));
    assert_eq!(charges, [2 * size_of::<Value>()]);

    let overflow = Value::list(vec![Value::I64(128)]);
    let refusal = rtdb_columnar::size_error();
    assert_eq!(with_declared_integers(overflow.clone(), &ty, &mut |_| Err(refusal.clone())), Err(refusal));
    assert_eq!(with_declared_integers(overflow, &ty, &mut |_| Ok(())).unwrap_err().code, rtdb_value::errors::OVERFLOW_ERROR);
    for value in [Value::U64(u64::MAX), Value::Null, Value::Bool(true)] {
        assert_eq!(with_declared_integers(value.clone(), &narrow, &mut |_| Ok(())), Ok(value));
    }
}

#[cfg(test)]
#[test]
fn record_and_map_members_use_their_own_declarations_and_sets_collapse_after_narrowing() {
    use rtdb_storage_encoding::logical::ScalarType as S;
    let ty = LogicalType::List {
        kind: ListKind::Map { sorted: true },
        element: Box::new(LogicalType::Struct([
            ("key".into(), LogicalType::Scalar(S::I8)),
            ("value".into(), LogicalType::Scalar(S::I16)),
        ].into())),
    };
    let record = LogicalType::Struct([("amounts".into(), ty)].into());
    let entry = |key, value| Value::Struct([
        ("amounts".into(), Value::Map { entries: vec![(key, value)], sorted: true }),
        ("other".into(), Value::I64(400)),
    ].into());
    assert_eq!(
        with_declared_integers(entry(Value::I64(-1), Value::I64(400)), &record, &mut |_| Ok(())),
        Ok(entry(Value::I8(-1), Value::I16(400))),
    );
    let ty = LogicalType::List { kind: ListKind::Set, element: Box::new(LogicalType::Scalar(S::I32)) };
    let input = Value::Set(vec![Value::I64(3), Value::I16(3), Value::I8(1)]);
    assert_eq!(with_declared_integers(input, &ty, &mut |_| Ok(())), Ok(Value::Set(vec![Value::I32(3), Value::I32(1)])));
}

fn rewrite_list(kind: &ListKind, element: &LogicalType, value: Value, fund: &mut dyn FnMut(usize) -> Result<()>) -> Result<Value> {
    match (kind, value) {
        (ListKind::List, Value::List(values)) => Ok(Value::List(listed(values, element, fund)?)),
        (ListKind::FixedSizeList(_), Value::FixedSizeList(values)) =>
            Ok(Value::FixedSizeList(listed(values, element, fund)?)),
        (kind, value) => rewrite_associative(kind, value, element, fund),
    }
}

fn rewrite_associative(kind: &ListKind, value: Value, element: &LogicalType, fund: &mut dyn FnMut(usize) -> Result<()>) -> Result<Value> {
    match (kind, value) {
        (ListKind::Set, Value::Set(values)) =>
            Ok(Value::set(values.into_iter().map(|value| with_declared_integers(value, element, fund)).collect::<Result<_>>()?)),
        (ListKind::Map { .. }, Value::Map { entries, sorted }) =>
            typed_map(entries, sorted, element, fund),
        (_, value) => Ok(value),
    }
}

fn any_short<'a>(mut types: impl Iterator<Item = &'a LogicalType>) -> bool {
    types.any(has_short_integer)
}
