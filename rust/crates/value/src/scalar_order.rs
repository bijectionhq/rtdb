//! The order within each scalar family of the sort and predicate order.
//!
//! `OrderKey::cmp` orders two keys of one family through these decisions: integers of every width, references,
//! days and the nanosecond lengths of time by their value (`integers`), booleans with false first (`bools`), and
//! pairs such as an instant's seconds and nanoseconds lexicographically (`then`). Text, keywords, binary values and
//! UUIDs order by their bytes through the verified byte order (`crate::lex::compare`, whose contract
//! `crate::lex_native::compare` carries for the vectorized comparison).
//!
//! Lean `RTDB.Query.Relational` states these orders (`byValue`, `boolOrder`, `Ordering.then`) and proves each
//! reflexive and antisymmetric (`byValue_refl`, `byValue_swap`, `then_refl`, `then_swap`, and for bytes
//! `contracted_refl`, `contracted_swap` from the byte order's contract). Those are the premises under which SQL
//! equality is the order's for that family (`compared_eq_refl`, `compared_eq_symm`). Verus area `scalar_order`
//! proves the code against the specs, and link area `scalar_order` proves the specs equal to the Lean orders.

#![allow(unexpected_cfgs)]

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
