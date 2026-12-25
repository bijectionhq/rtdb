//! The specification that stands for `filter/leaf.rs` and for the order of two values of one rank (`tuple_expr::alike`).
//! That order and a prefix have no definition here: the proof holds for any order in which two ids tie only as
//! [`alike_ties`] states.

use std::cmp::Ordering;

use vstd::prelude::*;
use crate::meaning::null;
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

/// What `tuple_expr::alike` answers.
pub uninterp spec fn settled(left: Value, right: Value) -> Ordering;

/// Two ids tie only where their bytes are the same. The law `a_tie_is_one_value` of the area `typed_value_order` proves it of
/// `tuple_expr::alike`.
pub axiom fn alike_ties(left: Value, right: Value)
    ensures settled(left, right) == Ordering::Equal ==> (left matches Value::Id(a) ==> (right matches Value::Id(b) ==> a@ == b@));

/// A null ties with a null alone, and two ids tie only where their bytes are the same.
pub proof fn ties(left: Value, right: Value)
    ensures
        order(left, right) == Ordering::Equal ==> null(left) == null(right),
        order(left, right) == Ordering::Equal ==> (left matches Value::Id(a) ==> (right matches Value::Id(b) ==> a@ == b@)),
{
    alike_ties(left, right);
}

pub uninterp spec fn prefixed(value: Value, prefix: Value) -> bool;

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
pub fn starts_with(value: &Value, prefix: &Value) -> (out: bool)
    ensures out == prefixed(*value, *prefix),
{
    unimplemented!()
}

}
