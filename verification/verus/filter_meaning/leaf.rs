//! The specification that stands for `filter/leaf.rs`. The order of two values, a prefix and a keyset position have no
//! definition here: the proof holds for any order in which two ids tie only where they are the same bytes. That a reader shows one value for a column is the premise of `read`.

use std::cmp::Ordering;

use vstd::prelude::*;
use crate::filter::{Column, Keyset, OrderKey};
use crate::meaning::holds_value;
use crate::model::Value;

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

pub uninterp spec fn order(left: Value, right: Value) -> Ordering;

/// Two ids tie only where their bytes are the same.
pub axiom fn tied_ids_are_one(left: Value, right: Value)
    requires order(left, right) == Ordering::Equal,
    ensures left matches Value::Id(a) ==> (right matches Value::Id(b) ==> a@ == b@);

pub uninterp spec fn prefixed(value: Value, prefix: Value) -> bool;

pub uninterp spec fn placed(order: Seq<OrderKey>, key: Keyset, row: spec_fn(Column) -> Value) -> Ordering;

#[verifier::external_body]
pub fn read<V: Cell, R: Fn(&Column) -> V>(read: &R, column: &Column) -> (out: V)
    ensures out.held() == shown::<V, R>(*read)(*column),
{
    read(column)
}

#[verifier::external_body]
pub fn compare(left: &Value, right: &Value) -> (out: Ordering)
    ensures out == order(*left, *right),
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
