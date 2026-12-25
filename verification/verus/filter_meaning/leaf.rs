//! The specification that stands for `filter/leaf.rs`. The order of two values is the one that production computes.

use std::cmp::Ordering;

use vstd::prelude::*;
use crate::meaning::{begins, null};
use crate::model::Value;
pub use crate::alike::settled;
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

/// A null ties with a null alone, and two ids tie only where their bytes are the same.
pub proof fn ties(left: Value, right: Value)
    ensures
        order(left, right) == Ordering::Equal ==> null(left) == null(right),
        order(left, right) == Ordering::Equal ==> (left matches Value::Id(a) ==> (right matches Value::Id(b) ==> a@ == b@)),
{
}

pub fn compare(left: &Value, right: &Value) -> (out: Ordering)
    ensures out == order(*left, *right),
{
    compare_values(left, right)
}

#[verifier::external_body]
pub fn text_begins(text: &str, prefix: &str) -> (out: bool)
    ensures out == begins(text@, prefix@),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn bytes_begin(bytes: &[u8], prefix: &[u8]) -> (out: bool)
    ensures out == begins(bytes@, prefix@),
{
    unimplemented!()
}

#[verifier::external_body]
pub fn same_bytes(left: &[u8], right: &[u8]) -> (out: bool)
    ensures out == (left@ == right@),
{
    unimplemented!()
}

}
