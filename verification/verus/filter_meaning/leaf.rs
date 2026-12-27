//! The specification that stands for `filter/leaf.rs`. The order of two values is the one that production computes.

use std::cmp::Ordering;

use vstd::prelude::*;
use crate::meaning::{begins, null};
use crate::model::Value;
pub use crate::alike::settled;
pub use crate::value_order::order;
use crate::value_order::compare_values;

verus! {

/// The geometry kernel supplies the decision for each area and stored value.
pub uninterp spec fn spatial_truth(area: u64, value: Value) -> Option<bool>;

pub trait Cell: Sized {
    spec fn held(&self) -> Value;

    fn value(&self) -> (out: &Value)
        ensures *out == self.held();

    fn spatial(&self, area: &u64) -> (out: Option<bool>)
        ensures out == spatial_truth(*area, self.held());
}

/// Without it no reader would exist, and the contracts would speak of nothing.
impl Cell for Value {
    open spec fn held(&self) -> Value { *self }

    fn value(&self) -> (out: &Value) { self }

    #[verifier::external_body]
    fn spatial(&self, area: &u64) -> (out: Option<bool>) { unimplemented!() }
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

}
