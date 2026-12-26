//! A column comparison eliminated by the planner follows from the equations between distinct positions.

use crate::{equal_columns::{agrees, classes, shares}, equality_step};
use vstd::prelude::*;

verus! {

fn implied_columns_agree(columns: usize, equations: &[(usize, usize)], left: usize, right: usize) -> (out: bool)
    requires
        left < columns, right < columns,
        forall|e: int| 0 <= e < equations@.len() ==>
            (#[trigger] equations@[e]).0 < columns && equations@[e].1 < columns,
    ensures
        out ==> left != right,
        forall|value: spec_fn(int) -> int| out && #[trigger] agrees(value, equations@, equations@.len() as int)
            ==> value(left as int) == value(right as int),
{
    if !equality_step::has_classes(equations.len()) { return false; }
    let labels = classes(columns, equations);
    let shared = equality_step::same_class(Some(labels[left]), Some(labels[right]));
    let implied = equality_step::implies(left == right, shared);
    if implied {
        assert(labels@[left as int] == labels@[right as int]);
        assert forall|value: spec_fn(int) -> int| #[trigger] agrees(value, equations@, equations@.len() as int)
            implies value(left as int) == value(right as int) by {
            assert(shares(value, labels@));
        }
    }
    implied
}

}
