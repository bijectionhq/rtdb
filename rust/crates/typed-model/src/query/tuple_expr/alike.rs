//! The order of two values of one rank that are neither nulls nor timestamps ([`super::compare_values`]).
//!
//! Exact numbers compare by value across scales, and two values that an ordered index holds compare as the scalars that it
//! encodes, so a walk of the index meets one column's values in this order. The Verus area is `typed_value_order`.

#![allow(unexpected_cfgs)]

use rtdb_schema::model::index_value::IndexValue;
use std::cmp::Ordering;

use rtdb_storage_encoding::index_key::compare_scalars;
#[cfg(all(verus_keep_ghost, typed_area))]
use {
    rtdb_storage_encoding::index_key::{Key, key, key_before},
    rtdb_scalar::decimal_order::{decimal_order, ten_to},
    rtdb_scalar::{lex, truth::Order},
};
#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

use super::unkeyed_order::unkeyed;
#[cfg(all(verus_keep_ghost, typed_area))]
use super::unkeyed_order::{unkeyed_order, well_kept};
#[cfg(all(verus_keep_ghost, typed_area))]
use rtdb_schema::model::index_value::value_key;
use rtdb_schema::model::Value;

#[cfg(all(verus_keep_ghost, typed_area))]
verus! {
/// An exact number: a coefficient and the scale below it.
pub open spec fn number(value: Value) -> Option<(int, int)> {
    match value {
        Value::Int64(number) => Some((number as int, 0)),
        Value::Decimal { scale, unscaled } => Some((unscaled as int, scale as int)),
        _ => None,
    }
}

pub open spec fn told(order: Order) -> Ordering {
    match order {
        Order::Less => Ordering::Less,
        Order::Equal => Ordering::Equal,
        Order::Greater => Ordering::Greater,
    }
}

pub open spec fn compared(a: Key, b: Key) -> Ordering {
    if a == b { Ordering::Equal } else if key_before(a, b) { Ordering::Less } else { Ordering::Greater }
}

/// The order of two values of one rank. A kind that is no number and that no index holds has an order of its own.
pub open spec fn settled(left: Value, right: Value) -> Ordering {
    match (number(left), number(right)) {
        (Some(a), Some(b)) => told(decimal_order(a.0, a.1, b.0, b.1)),
        _ => match (value_key(left), value_key(right)) {
            (Some(a), Some(b)) => compared(a, b),
            _ => unkeyed_order(left, right),
        },
    }
}

/// Of two different keys exactly one comes first.
pub proof fn one_key_comes_first(a: Key, b: Key)
    ensures key_before(a, b) == (a != b && !key_before(b, a)),
{
    match (a, b) {
        (Key::Utf8(x), Key::Utf8(y)) => { lex::order(x, y); }
        (Key::Binary(x), Key::Binary(y)) => { lex::order(x, y); }
        (Key::Id(x), Key::Id(y)) => { lex::order(x, y); }
        _ => {}
    }
}

/// Two integers are two decimals without places.
pub proof fn integers_are_decimals(a: i64, b: i64)
    ensures told(decimal_order(a as int, 0, b as int, 0)) == compared(Key::Int64(a), Key::Int64(b)),
{
    assert(ten_to(0) == 1);
    assert(b * ten_to(0) == b) by (nonlinear_arith) requires ten_to(0) == 1;
}
}

/// The order of two exact numbers by value.
#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out => ensures
    out == told(decimal_order(left as int, left_scale as int, right as int, right_scale as int)),
))]
fn compare_decimals(left: i128, left_scale: u8, right: i128, right_scale: u8) -> Ordering {
    match rtdb_scalar::decimal_order::exact(left, left_scale, right, right_scale) {
        rtdb_scalar::truth::Order::Less => Ordering::Less,
        rtdb_scalar::truth::Order::Equal => Ordering::Equal,
        rtdb_scalar::truth::Order::Greater => Ordering::Greater,
    }
}

#[cfg_attr(all(verus_keep_ghost, typed_area), verus_spec(out =>
    requires well_kept(*left), well_kept(*right),
    ensures out == settled(*left, *right),
))]
pub(super) fn alike(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Decimal { scale: s1, unscaled: u1 }, Value::Decimal { scale: s2, unscaled: u2 }) => compare_decimals(*u1, *s1, *u2, *s2),
        (Value::Decimal { scale, unscaled }, Value::Int64(n)) => compare_decimals(*unscaled, *scale, i128::from(*n), 0),
        (Value::Int64(n), Value::Decimal { scale, unscaled }) => compare_decimals(i128::from(*n), 0, *unscaled, *scale),
        _ => match (left.ordered_scalar(), right.ordered_scalar()) {
            (Some(a), Some(b)) => {
                #[cfg(all(verus_keep_ghost, typed_area))]
                proof! {
                    one_key_comes_first(key(a), key(b));
                    one_key_comes_first(key(b), key(a));
                    if *left is Int64 && *right is Int64 { integers_are_decimals((*left)->Int64_0, (*right)->Int64_0); }
                }
                compare_scalars(a, b)
            }
            _ => unkeyed(left, right),
        },
    }
}
