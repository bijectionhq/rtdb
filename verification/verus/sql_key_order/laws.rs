//! The order of stored keys is SQL's order of the values, so a key range answers a comparison of SQL.
//!
//! `OrderKey::cmp` and `OrderKey::sql_cmp` (`rust/crates/storage-encoding/src/order.rs`) compare two values of one family by the
//! functions that `sql_order`, `float_sql_order` and `instant_sql_order` call here, and an index stores the same values as
//! `Scalar`s (`rust/crates/format-keys/src/ordered_index_key.rs`).

use crate::comparison::{Comparison, admits};
use crate::decimal_order::{decimal_order, decimals, ten_to};
use crate::field::{Key, Scalar, key, key_before, tag};
use crate::float_bits::{bounds_a_range, key_of, numeric, numeric_key};
use crate::lex_native;
use crate::scalar_order::{bools, floats, int_order, integers, then_order};
use crate::truth::Order;
use std::cmp::Ordering;
use vstd::prelude::*;

verus! {

/// `order` is how the keys lie.
pub open spec fn agrees(held: Key, value: Key, order: Order) -> bool {
    &&& tag(held) == tag(value)
    &&& (order == Order::Less) == key_before(held, value)
    &&& (order == Order::Equal) == (held == value)
    &&& (order == Order::Greater) == key_before(value, held)
}

/// What a comparison of SQL answers over two present values.
pub open spec fn answered(op: Comparison, order: Order) -> bool {
    match op {
        Comparison::Eq => order == Order::Equal,
        Comparison::Lt => order == Order::Less,
        Comparison::LtEq => order != Order::Greater,
        Comparison::Gt => order == Order::Greater,
        Comparison::GtEq => order != Order::Less,
    }
}

/// Two values that one ordered column can hold: of one variant, and decimals of one precision and scale.
pub open spec fn one_family(held: Key, value: Key) -> bool {
    match (held, value) {
        (Key::Bool(_), Key::Bool(_)) => true,
        (Key::Int128(_), Key::Int128(_)) => true,
        (Key::Day(_), Key::Day(_)) => true,
        (Key::Utf8(_), Key::Utf8(_)) => true,
        (Key::Binary(_), Key::Binary(_)) => true,
        (Key::Id(_), Key::Id(_)) => true,
        (Key::Decimal(p, s, _), Key::Decimal(q, t, _)) => p == q && s == t,
        _ => false,
    }
}

// LAW READ-KEY-8-SQL. Where the keys lie as SQL orders the values, the range of a comparison (READ-KEY-6) holds exactly the
// values that SQL answers it for.
pub proof fn a_range_answers_sql(op: Comparison, held: Key, value: Key, order: Order)
    requires agrees(held, value, order),
    ensures admits(op, held, value) == answered(op, order),
{}

fn from_native(order: Ordering) -> (out: Order)
    ensures
        (out == Order::Less) == (order == Ordering::Less),
        (out == Order::Equal) == (order == Ordering::Equal),
        (out == Order::Greater) == (order == Ordering::Greater),
{
    match order {
        Ordering::Less => Order::Less,
        Ordering::Equal => Order::Equal,
        Ordering::Greater => Order::Greater,
    }
}

/// The arms of `OrderKey::sql_cmp` for one family. Floats and instants have their own laws below.
pub fn sql_order(held: Scalar<'_>, value: Scalar<'_>) -> (out: Option<Order>)
    ensures
        out is Some == one_family(key(held), key(value)),
        out matches Some(order) ==> agrees(key(held), key(value), order),
{
    match (held, value) {
        (Scalar::Bool(a), Scalar::Bool(b)) => Some(bools(a, b)),
        (Scalar::Int128(a), Scalar::Int128(b)) => Some(integers(a, b)),
        (Scalar::Day(a), Scalar::Day(b)) => Some(integers(a as i128, b as i128)),
        (Scalar::Utf8(a), Scalar::Utf8(b)) => Some(from_native(lex_native::compare(a, b))),
        (Scalar::Binary(a), Scalar::Binary(b)) => Some(from_native(lex_native::compare(a, b))),
        (Scalar::Id(a), Scalar::Id(b)) => Some(from_native(lex_native::compare(a, b))),
        (Scalar::Decimal(p, s, a), Scalar::Decimal(q, t, b)) => {
            if p == q && s == t {
                proof {
                    assert(ten_to(0) == 1);
                    assert(b as int * 1 == b as int);
                    assert(decimal_order(a as int, s as int, b as int, s as int)
                        == crate::decimal_order::by_value(a as int, b as int));
                }
                decimals(a, s as i32, b, s as i32)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Floats compare by their numeric values and are stored by their total order. The two agree beside every value that
/// bounds a range (`float_bits::bounds_a_range`).
pub fn float_sql_order(held: u64, value: u64) -> (order: Order)
    requires
        key_of(value) != 0xffff_ffff_ffff_ffff, key_of(value) != 0x8000_0000_0000_0000,
        key_of(value) != 0x7fff_ffff_ffff_ffff,
    ensures agrees(Key::Float64(key_of(held)), Key::Float64(key_of(value)), order),
{
    proof {
        numeric_key(held);
        numeric_key(value);
    }
    floats(numeric(held), numeric(value))
}

/// The production range check admits exactly the bounds for which we use the SQL range law.
pub fn checked_float_range(op: Comparison, held: u64, value: u64) -> (out: Option<Order>)
    ensures
        out is Some <==> (key_of(value) != u64::MAX && key_of(value) != 0x8000_0000_0000_0000
            && key_of(value) != 0x7fff_ffff_ffff_ffff),
        out matches Some(order) ==> agrees(Key::Float64(key_of(held)), Key::Float64(key_of(value)), order),
        out matches Some(order) ==>
            admits(op, Key::Float64(key_of(held)), Key::Float64(key_of(value))) == answered(op, order),
{
    if !bounds_a_range(crate::float_bits::key(value)) { return None; }
    let order = float_sql_order(held, value);
    proof {
        a_range_answers_sql(op, Key::Float64(key_of(held)), Key::Float64(key_of(value)), order);
    }
    Some(order)
}

/// A walk in key order is a walk in SQL order for any floats: only the zeros are apart as keys and equal in SQL.
pub fn a_float_walk_is_in_sql_order(first: u64, next: u64) -> (order: Order)
    requires key_of(first) <= key_of(next),
    ensures
        order != Order::Greater,
        order == Order::Equal && key_of(first) != key_of(next)
            ==> first == 0x8000_0000_0000_0000 && key_of(next) == 0x8000_0000_0000_0000,
{
    proof {
        numeric_key(first);
        numeric_key(next);
    }
    floats(numeric(first), numeric(next))
}

/// The seconds and nanoseconds of `Timestamp::epoch_parts`.
pub open spec fn epoch_parts(micros: i64) -> (int, int) {
    (micros as int / 1_000_000, (micros as int % 1_000_000) * 1_000)
}

/// Instants compare by second and then by nanosecond, and are stored by microsecond.
pub proof fn instant_sql_order(held: i64, value: i64) -> (order: Order)
    ensures
        order == then_order(
            int_order(epoch_parts(held).0, epoch_parts(value).0), int_order(epoch_parts(held).1, epoch_parts(value).1),
        ),
        agrees(Key::Timestamp(held), Key::Timestamp(value), order),
{
    let (a, b) = (held as int, value as int);
    assert(a == 1_000_000 * (a / 1_000_000) + a % 1_000_000 && 0 <= a % 1_000_000 < 1_000_000);
    assert(b == 1_000_000 * (b / 1_000_000) + b % 1_000_000 && 0 <= b % 1_000_000 < 1_000_000);
    then_order(
        int_order(epoch_parts(held).0, epoch_parts(value).0), int_order(epoch_parts(held).1, epoch_parts(value).1),
    )
}

}
