//! The specification that stands for `filter/leaf.rs`. The order of two values is the one that production computes.

use std::cmp::Ordering;

use vstd::{prelude::*, string::StrSliceExecFns};
use crate::meaning::{begins, null};
use crate::model::Value;
pub use crate::alike::settled;
pub use crate::value_order::order;
use crate::value_order::compare_values;

verus! {

/// The geometry kernel supplies the decision for each area and non-null value.
pub uninterp spec fn geometry_truth(area: u64, value: Value) -> Option<bool>;

pub open spec fn spatial_truth(area: u64, value: Value) -> Option<bool> {
    if null(value) { None } else { geometry_truth(area, value) }
}

pub fn field(column: &u64) -> (out: crate::filter::Column)
    ensures out == crate::filter::Column::Field(*column),
{
    crate::filter::Column::Field(*column)
}

pub trait Cell: Sized {
    spec fn held(&self) -> Value;

    fn value(&self) -> (out: &Value)
        ensures *out == self.held();

    fn spatial(&self, area: &u64) -> (out: Option<bool>)
        ensures out == spatial_truth(*area, self.held());
}

/// A prepared scorer answers for this cell's value at every area.
struct Scored<F: Fn(u64) -> Option<bool>> {
    value: Value,
    score: F,
}

impl<F: Fn(u64) -> Option<bool>> Scored<F> {
    #[verifier::type_invariant]
    spec fn prepared(&self) -> bool {
        &&& forall|area: u64| #[trigger] call_requires(self.score, (area,))
        &&& forall|area: u64, answer: Option<bool>| #[trigger] call_ensures(self.score, (area,), answer)
            ==> answer == spatial_truth(area, self.value)
    }
}

impl<F: Fn(u64) -> Option<bool>> Cell for Scored<F> {
    closed spec fn held(&self) -> Value { self.value }

    fn value(&self) -> (out: &Value) { &self.value }

    fn spatial(&self, area: &u64) -> (out: Option<bool>) {
        proof { use_type_invariant(self); }
        (self.score)(*area)
    }
}

/// A null row supplies a concrete reader without calling the geometry kernel.
fn null_cell(area: u64) {
    let score = |_area: u64| -> (answer: Option<bool>) ensures answer == None { None };
    let cell = Scored { value: Value::Null, score };
    let value = cell.value();
    let answer = cell.spatial(&area);
    assert(null(*value) && answer is None);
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

pub fn text_begins(text: &str, prefix: &str) -> (out: bool)
    ensures out == begins(text@, prefix@),
{
    let end = prefix.unicode_len();
    if end > text.unicode_len() { return false; }
    let mut at = 0usize;
    while at < end
        invariant
            at <= end, end == prefix@.len(), end <= text@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] text@[i] == prefix@[i],
        decreases end - at,
    {
        if text.get_char(at) != prefix.get_char(at) {
            assert(text@.subrange(0, end as int)[at as int] != prefix@[at as int]);
            return false;
        }
        at += 1;
    }
    assert(text@.subrange(0, end as int) =~= prefix@);
    true
}

}
