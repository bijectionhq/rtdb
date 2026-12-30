//! What a comparison of two flat cells means: integers, booleans and text or bytes, with a null beside them.
//!
//! This is the one place that says it. `compares` gives the answer for two cells, unknown beside a null, and every plan
//! that compares such cells states its own contract in these words:
//!
//! - a row by the functions here and `rtdb_scalar::truth::compared`,
//! - a page of cells as the same answer at each row (`rtdb_query::operators::flat_scan`),
//! - the bounds of a page as a test that may keep too much and never leaves an answer out (`rtdb_format::key_bound`).
//!
//! The laws are `cells_have_one_order`, `a_swapped_comparison_is_mirrored`, `a_failed_comparison_is_the_negated_one`,
//! `one_of_three_holds` and `a_null_is_unknown`. Floats are not here: Verus has no arithmetic of binary64, so their order is
//! stated over their bits (`rtdb_value::scalar_order::floats`). `verification/verus/flat_truth` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex_native;
use rtdb_value::scalar_order;
use rtdb_scalar::truth::{Order, Relation};

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use rtdb_value::scalar_order::{bool_order, int_order, reverse_order};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::truth::{comparison, holds, negation};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A present cell. An integer is its number, whatever the width of its column.
pub ghost enum Flat {
    Bool(bool),
    Integer(int),
    Text(Seq<u8>),
}

/// Bytes compare unsigned from the first one on, and a proper prefix is less.
pub open spec fn text_order(left: Seq<u8>, right: Seq<u8>) -> Order {
    if left == right { Order::Equal } else if lex::before(left, right) { Order::Less } else { Order::Greater }
}

/// Two cells of one kind. Cells of two kinds take the order over all values (`crate::order::OrderKey`).
pub open spec fn alike(left: Flat, right: Flat) -> bool {
    match (left, right) {
        (Flat::Bool(_), Flat::Bool(_)) => true,
        (Flat::Integer(_), Flat::Integer(_)) => true,
        (Flat::Text(_), Flat::Text(_)) => true,
        _ => false,
    }
}

/// Where the left cell lies against the right one. It says something only of two cells that are `alike`.
pub open spec fn placed(left: Flat, right: Flat) -> Order {
    match (left, right) {
        (Flat::Bool(left), Flat::Bool(right)) => bool_order(left, right),
        (Flat::Integer(left), Flat::Integer(right)) => int_order(left, right),
        (Flat::Text(left), Flat::Text(right)) => text_order(left, right),
        _ => Order::Equal,
    }
}

/// The answer of `left relation right`, where `None` is a null operand and a null answer.
pub open spec fn compares(relation: Relation, left: Option<Flat>, right: Option<Flat>) -> Option<bool> {
    comparison(relation, match (left, right) {
        (Some(left), Some(right)) => Some(placed(left, right)),
        _ => None,
    })
}

/// Law FLAT-ORDER-1. The cells of one kind have one total order, and it ties exactly the equal ones.
pub proof fn cells_have_one_order(a: Flat, b: Flat, c: Flat)
    requires alike(a, b), alike(b, c),
    ensures
        (placed(a, b) == Order::Equal) == (a == b),
        placed(b, a) == reverse_order(placed(a, b)),
        placed(a, b) == Order::Less && placed(b, c) == Order::Less ==> placed(a, c) == Order::Less,
{
    match (a, b, c) {
        (Flat::Text(x), Flat::Text(y), Flat::Text(z)) => {
            lex::order(x, y);
            lex::order(y, z);
            lex::order(x, z);
            if lex::before(x, y) && lex::before(y, z) { lex::transitive(x, y, z); }
        }
        _ => {}
    }
}

/// Law FLAT-ORDER-2. `a < b` is `b > a`, also beside a null.
pub proof fn a_swapped_comparison_is_mirrored(relation: Relation, mirror: Relation, left: Option<Flat>, right: Option<Flat>)
    requires
        left matches Some(l) ==> (right matches Some(r) ==> alike(l, r)),
        forall|order: Order| holds(mirror, reverse_order(order)) == #[trigger] holds(relation, order),
    ensures compares(mirror, right, left) == compares(relation, left, right),
{
    if let (Some(l), Some(r)) = (left, right) {
        cells_have_one_order(l, r, r);
        assert(holds(mirror, reverse_order(placed(l, r))) == holds(relation, placed(l, r)));
    }
}

/// `other` holds on exactly the orders on which `relation` does not.
pub open spec fn is_negation(relation: Relation, other: Relation) -> bool {
    holds(other, Order::Less) == !holds(relation, Order::Less)
        && holds(other, Order::Equal) == !holds(relation, Order::Equal)
        && holds(other, Order::Greater) == !holds(relation, Order::Greater)
}

/// Law FLAT-ORDER-3. `NOT (a < b)` is `a >= b`, also beside a null, where both are unknown.
pub proof fn a_failed_comparison_is_the_negated_one(relation: Relation, other: Relation, left: Option<Flat>, right: Option<Flat>)
    requires is_negation(relation, other),
    ensures compares(other, left, right) == negation(compares(relation, left, right)),
{
    if let (Some(l), Some(r)) = (left, right) {
        assert(holds(other, placed(l, r)) == !holds(relation, placed(l, r)));
    }
}

/// The comparison of two present cells is true.
pub open spec fn is_true(relation: Relation, left: Flat, right: Flat) -> bool {
    compares(relation, Some(left), Some(right)) == Some(true)
}

/// Law FLAT-ORDER-4. Exactly one of `<`, `=` and `>` is true of two present cells.
pub proof fn one_of_three_holds(left: Flat, right: Flat)
    ensures
        is_true(Relation::Lt, left, right) || is_true(Relation::Eq, left, right) || is_true(Relation::Gt, left, right),
        !(is_true(Relation::Lt, left, right) && is_true(Relation::Eq, left, right)),
        !(is_true(Relation::Eq, left, right) && is_true(Relation::Gt, left, right)),
        !(is_true(Relation::Lt, left, right) && is_true(Relation::Gt, left, right)),
{
}

/// Law FLAT-ORDER-5. Every comparison beside a null is unknown, `=` and `<>` too.
pub proof fn a_null_is_unknown(relation: Relation, cell: Option<Flat>)
    ensures
        compares(relation, None, cell) == None::<bool>,
        compares(relation, cell, None) == None::<bool>,
{
}

}

/// Where the integer `left` lies against `right`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == int_order(left as int, right as int)))]
pub fn integers(left: i64, right: i64) -> Order { scalar_order::integers(left as i128, right as i128) }

/// Where the text or bytes `left` lie against `right`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == text_order(left@, right@)))]
pub fn texts(left: &[u8], right: &[u8]) -> Order {
    match lex_native::compare(left, right) {
        Ordering::Less => Order::Less,
        Ordering::Equal => Order::Equal,
        Ordering::Greater => Order::Greater,
    }
}

/// The comparison that says the same with its operands swapped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|order: Order| holds(out, reverse_order(order)) == #[trigger] holds(relation, order),
))]
pub fn mirrored(relation: Relation) -> Relation {
    match relation {
        Relation::Eq => Relation::Eq,
        Relation::NotEq => Relation::NotEq,
        Relation::Lt => Relation::Gt,
        Relation::LtEq => Relation::GtEq,
        Relation::Gt => Relation::Lt,
        Relation::GtEq => Relation::LtEq,
    }
}

/// The comparison that is true exactly where this one is false.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_negation(relation, out),
        forall|order: Order| holds(out, order) == !#[trigger] holds(relation, order),
))]
pub fn negated(relation: Relation) -> Relation {
    match relation {
        Relation::Eq => Relation::NotEq,
        Relation::NotEq => Relation::Eq,
        Relation::Lt => Relation::GtEq,
        Relation::LtEq => Relation::Gt,
        Relation::Gt => Relation::LtEq,
        Relation::GtEq => Relation::Lt,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_scalar::truth::{compared, not};

    const RELATIONS: [Relation; 6] =
        [Relation::Eq, Relation::NotEq, Relation::Lt, Relation::LtEq, Relation::Gt, Relation::GtEq];

    #[test]
    fn a_swap_mirrors_and_a_negation_reverses_every_answer() {
        for relation in RELATIONS {
            for order in [None, Some(Order::Less), Some(Order::Equal), Some(Order::Greater)] {
                assert_eq!(compared(mirrored(relation), order.map(scalar_order::reversed)), compared(relation, order));
                assert_eq!(compared(negated(relation), order), not(compared(relation, order)));
            }
        }
    }

    #[test]
    fn the_flat_orders_are_those_of_the_general_order() {
        use crate::order::OrderKey;
        for (left, right) in [(i64::MIN, i64::MAX), (-1, 0), (7, 7), (i64::MAX, i64::MIN)] {
            assert_eq!(integers(left, right), OrderKey::Int(left.into()).sql_cmp(&OrderKey::Int(right.into())).unwrap().into());
        }
        for (left, right) in [("", "a"), ("a", "a"), ("a", "ab"), ("z", "\u{e9}")] {
            assert_eq!(texts(left.as_bytes(), right.as_bytes()), left.cmp(right).into());
        }
    }
}
