//! The specification that stands for `filter/leaf.rs` and for the order of two values of one rank (`tuple_expr::alike`).
//! That order, a prefix and a keyset position have no definition here: the proof holds for any order whose ties are as
//! [`alike_ties`] states. That a reader shows one value for a column is the premise of `read`.

use std::cmp::Ordering;

use vstd::prelude::*;
use crate::filter::{Column, Keyset, OrderKey};
use crate::meaning::{holds_value, null};
use crate::model::Value;
pub use crate::value_order::order;
use crate::value_order::compare_values;

verus! {

pub trait Cell: Sized {
    spec fn held(&self) -> Value;

    fn value(&self) -> (out: &Value)
        ensures *out == self.held();
}

/// Without it no reader would exist, and the contracts would speak of nothing.
impl Cell for Value {
    open spec fn held(&self) -> Value { *self }

    fn value(&self) -> (out: &Value) { self }
}

/// The row that a reader shows.
pub uninterp spec fn shown<V, R>(read: R) -> spec_fn(Column) -> Value;

/// What `tuple_expr::alike` answers.
pub uninterp spec fn settled(left: Value, right: Value) -> Ordering;

/// A tie is mutual, and two ids tie only where their bytes are the same.
pub axiom fn alike_ties(left: Value, right: Value)
    ensures
        (settled(left, right) == Ordering::Equal) == (settled(right, left) == Ordering::Equal),
        settled(left, right) == Ordering::Equal ==> (left matches Value::Id(a) ==> (right matches Value::Id(b) ==> a@ == b@));

/// A tie is mutual. A null ties with a null alone, and two ids tie only where their bytes are the same.
pub proof fn ties(left: Value, right: Value)
    ensures
        (order(left, right) == Ordering::Equal) == (order(right, left) == Ordering::Equal),
        order(left, right) == Ordering::Equal ==> null(left) == null(right),
        order(left, right) == Ordering::Equal ==> (left matches Value::Id(a) ==> (right matches Value::Id(b) ==> a@ == b@)),
{
    alike_ties(left, right);
}

pub uninterp spec fn prefixed(value: Value, prefix: Value) -> bool;

pub uninterp spec fn placed(order: Seq<OrderKey>, key: Keyset, row: spec_fn(Column) -> Value) -> Ordering;

#[verifier::external_body]
pub fn read<V: Cell, R: Fn(&Column) -> V>(reader: &R, column: &Column) -> (out: V)
    ensures out.held() == shown::<V, R>(*reader)(*column),
{
    reader(column)
}

pub fn compare(left: &Value, right: &Value) -> (out: Ordering)
    ensures out == order(*left, *right),
{
    compare_values(left, right)
}

#[verifier::external_body]
pub fn alike(left: &Value, right: &Value) -> (out: Ordering)
    ensures out == settled(*left, *right),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn contains(values: &[Value], value: &Value) -> (out: bool)
    ensures out == holds_value(values@, *value),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn starts_with(value: &Value, prefix: &Value) -> (out: bool)
    ensures out == prefixed(*value, *prefix),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn position<V: Cell, R: Fn(&Column) -> V>(order: &[OrderKey], key: &Keyset, read: &R) -> (out: Ordering)
    ensures out == placed(order@, *key, shown::<V, R>(*read)),
{
    unimplemented!()
}

}
