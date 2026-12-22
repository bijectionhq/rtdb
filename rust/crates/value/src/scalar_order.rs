//! The order within each scalar family of the sort and predicate order.
//!
//! `OrderKey::cmp` orders two keys of one family through these decisions: integers of every width, references,
//! days and the nanosecond lengths of time by their value (`integers`), booleans with false first (`bools`), and
//! pairs such as an instant's seconds and nanoseconds lexicographically (`then`). Text, keywords, binary values and
//! UUIDs order by their bytes through the verified byte order (`crate::lex::compare`, whose contract
//! `crate::lex_native::compare` carries for the vectorized comparison).
//!
//! Binary64 has two relations (spec `read.allium`, `sql.allium`). The key relation (`floats`) is the total order of the
//! order words (`crate::float_bits::key`): negative zero before positive zero, every NaN one greatest value. Typed keys,
//! groups, orders and extrema use it, and SQL uses it over numeric values (`crate::float_bits::numeric`), where the zeros
//! tie. The predicate relation (`ieee`) is IEEE 754: a NaN leaves its operands unordered and the zeros are equal.
//! Wherever it orders two values strictly, the key relation orders them the same way (`predicate_coarsens_key`), and a
//! key tie of numbers is a predicate tie. Lean `Relational.keyRelation`, `predicateRelation` and
//! `predicate_coarsens_key` state the same over an abstract binary64, and `RTDB.Query.Binary64` instantiates them on
//! the bits: `keyRelation_decode` is `floats`, `predicateRelation_decode` is `ieee`, and `numeric_adjacent` discharges
//! the law's premise (link area `float_bits`).
//!
//! Lean `RTDB.Query.Relational` states these orders (`byValue`, `boolOrder`, `Ordering.then`) and proves each
//! reflexive and antisymmetric (`byValue_refl`, `byValue_swap`, `then_refl`, `then_swap`, and for bytes
//! `contracted_refl`, `contracted_swap` from the byte order's contract). Those are the premises under which SQL
//! equality is the order's for that family (`compared_eq_refl`, `compared_eq_symm`). Verus area `scalar_order`
//! proves the code against the specs, and link area `scalar_order` proves the specs equal to the Lean orders.

#![allow(unexpected_cfgs)]

use crate::float_bits;
use crate::truth::Order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn int_order(left: int, right: int) -> Order {
    if left < right {
        Order::Less
    } else if right < left {
        Order::Greater
    } else {
        Order::Equal
    }
}

pub open spec fn bool_order(left: bool, right: bool) -> Order {
    int_order(if left { 1 } else { 0 }, if right { 1 } else { 0 })
}

pub open spec fn then_order(first: Order, second: Order) -> Order {
    match first {
        Order::Equal => second,
        _ => first,
    }
}

/// The key relation of two binary64 values: the order of their order words.
pub open spec fn key_order(left: u64, right: u64) -> Order {
    int_order(float_bits::key_of(left) as int, float_bits::key_of(right) as int)
}

/// The predicate relation of two binary64 values: unordered beside a NaN, else the key order of their numeric values.
pub open spec fn ieee_order(left: u64, right: u64) -> Option<Order> {
    if float_bits::nan(left) || float_bits::nan(right) {
        None
    } else {
        Some(key_order(float_bits::numeric_of(left), float_bits::numeric_of(right)))
    }
}

/// The law relating the two relations: a strict predicate decision is the key relation's, and two numbers that tie
/// as keys tie as predicates.
pub proof fn predicate_coarsens_key(left: u64, right: u64)
    ensures
        ieee_order(left, right) == Some(Order::Less) ==> key_order(left, right) == Order::Less,
        ieee_order(left, right) == Some(Order::Greater) ==> key_order(left, right) == Order::Greater,
        !float_bits::nan(left) && key_order(left, right) == Order::Equal ==> ieee_order(left, right) == Some(Order::Equal),
{
    float_bits::numeric_key(left);
    float_bits::numeric_key(right);
    float_bits::classes(left, right);
}

}

/// The order of two integers by value. Every integer family widens to `i128` without loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == int_order(left as int, right as int),
))]
pub fn integers(left: i128, right: i128) -> Order {
    if left < right {
        Order::Less
    } else if left > right {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// The order of two booleans: false before true.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bool_order(left, right),
))]
pub fn bools(left: bool, right: bool) -> Order {
    if !left && right {
        Order::Less
    } else if left && !right {
        Order::Greater
    } else {
        Order::Equal
    }
}

/// A lexicographic pair: the first order unless it ties, then the second.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == then_order(first, second),
))]
pub fn then(first: Order, second: Order) -> Order {
    match first {
        Order::Equal => second,
        Order::Less => Order::Less,
        Order::Greater => Order::Greater,
    }
}

/// The key relation of two binary64 values, given as bits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == key_order(left, right),
))]
pub fn floats(left: u64, right: u64) -> Order {
    integers(float_bits::key(left) as i128, float_bits::key(right) as i128)
}

/// The predicate relation of two binary64 values, given as bits: `None` when a NaN leaves them unordered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ieee_order(left, right),
))]
pub fn ieee(left: u64, right: u64) -> Option<Order> {
    if float_bits::is_nan(left) || float_bits::is_nan(right) {
        None
    } else {
        Some(floats(float_bits::numeric(left), float_bits::numeric(right)))
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use std::cmp::Ordering;

    #[test]
    fn the_decisions_agree_with_the_standard_order() {
        for (left, right) in [(i128::MIN, 0), (-1, -1), (7, -7), (i128::MAX, i128::MAX - 1)] {
            assert_eq!(Ordering::from(integers(left, right)), left.cmp(&right));
        }
        for left in [false, true] {
            for right in [false, true] {
                assert_eq!(Ordering::from(bools(left, right)), left.cmp(&right));
            }
        }
        for first in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
            for second in [Ordering::Less, Ordering::Equal, Ordering::Greater] {
                assert_eq!(Ordering::from(then(first.into(), second.into())), first.then(second));
            }
        }
    }
}
