// Two values that `=` puts together are one key of a join, a group and a DISTINCT, and a key that decides alone separates
// what `=` separates.

use crate::{
    float_bits::numeric_of,
    key::OrderKey,
    number_word::NumberWord,
    scalar_order::{Numeral, int_float_order, is_numeral, key_order, numeral_of_integer, one_numeral},
    settled::settled_order,
    truth::Order,
};
use vstd::prelude::*;

verus! {

pub enum Number { Integer(i64), Double(u64) }

/// What `NumberWord` reads of a number.
pub open spec fn read_as(number: Number, word: Numeral) -> bool {
    match number {
        Number::Integer(value) => word == Numeral::Integer(value),
        Number::Double(bits) => is_numeral(bits, word),
    }
}

/// `=` of two numbers, as `OrderKey::walk` decides it: by value, over the numeric form that `TotalF64` keeps.
pub open spec fn equal(left: Number, right: Number) -> bool {
    match (left, right) {
        (Number::Integer(a), Number::Integer(b)) => a == b,
        (Number::Integer(n), Number::Double(bits)) | (Number::Double(bits), Number::Integer(n)) =>
            int_float_order(n as int, numeric_of(bits)) == Order::Equal,
        (Number::Double(a), Number::Double(b)) => key_order(numeric_of(a), numeric_of(b)) == Order::Equal,
    }
}

// LAW: two numbers that `=` puts together have one word, both zeros and every NaN included.
pub proof fn equal_numbers_have_one_word(left: Number, right: Number, a: Numeral, b: Numeral)
    requires read_as(left, a), read_as(right, b), equal(left, right),
    ensures a == b,
{
    match (left, right) {
        (Number::Integer(_), Number::Integer(_)) => {}
        (Number::Integer(n), Number::Double(bits)) => numeral_of_integer(n, bits, b),
        (Number::Double(bits), Number::Integer(n)) => numeral_of_integer(n, bits, a),
        (Number::Double(x), Number::Double(y)) => one_numeral(x, y, a, b),
    }
}

fn hash_input(number: Number) -> (out: Numeral)
    ensures read_as(number, out),
{
    let word = match number {
        Number::Integer(n) => NumberWord::integer(n),
        Number::Double(bits) => NumberWord::double(bits),
    };
    word.read()
}

/// Equal numbers supply the same numeral to the hash through the production constructors and reader.
pub fn equal_hash_inputs(left: Number, right: Number) -> (out: (Numeral, Numeral))
    requires equal(left, right),
    ensures read_as(left, out.0), read_as(right, out.1), out.0 == out.1,
{
    let a = hash_input(left);
    let b = hash_input(right);
    proof { equal_numbers_have_one_word(left, right, a, b); }
    (a, b)
}

// LAW: a flat integer or boolean key decides alone: `=` holds exactly where the cells are the same. A text or a binary
// value does so by its bytes (area `settled_keys`, `a_tie_has_the_same_bytes`). No other scalar is a flat key but an
// instant.
pub proof fn a_flat_key_decides_alone(a: i64, b: i64, x: bool, y: bool)
    ensures
        settled_order(OrderKey::Int(a as i128), OrderKey::Int(b as i128)) == Some(Order::Equal) <==> a == b,
        settled_order(OrderKey::Bool(x), OrderKey::Bool(y)) == Some(Order::Equal) <==> x == y,
{
}

pub enum Unit { Second, Millisecond, Microsecond, Nanosecond }

/// The second and the nanosecond within it that a count of ticks stands for (`OrderKey::from_timestamp`).
pub open spec fn instant_at(ticks: int, unit: Unit) -> (int, int) {
    match unit {
        Unit::Second => (ticks, 0),
        Unit::Millisecond => (ticks / 1_000, ticks % 1_000 * 1_000_000),
        Unit::Microsecond => (ticks / 1_000_000, ticks % 1_000_000 * 1_000),
        Unit::Nanosecond => (ticks / 1_000_000_000, ticks % 1_000_000_000),
    }
}

// LAW: two instants of one unit are equal exactly where their ticks are. So an instant decides alone among the keys of its
// own unit, which is why the unit is a part of `KeyKind`.
pub proof fn an_instant_decides_alone_in_its_unit(a: int, b: int, unit: Unit)
    ensures instant_at(a, unit) == instant_at(b, unit) <==> a == b,
{
}

} // verus!
