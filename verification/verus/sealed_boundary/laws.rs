// What a boundary root may leave out. Each law calls the shipped functions.
use crate::sealed_step::{masked_through, published_end};
use vstd::prelude::*;

verus! {

/// Two recoveries that find a root at the boundary found it at the same end.
fn a_boundary_is_at_one_end(through: u64, first: u64, second: u64) {
    let left = published_end(through, first);
    let right = published_end(through, second);
    assert(left is Boundary && right is Boundary ==> first == second);
}

/// Masks that cover an erase cover every earlier one.
fn masks_cover_a_prefix(earlier: u64, owed: u64, marked: Option<u64>)
    requires earlier <= owed,
{
    let later = masked_through(owed, marked);
    let before = masked_through(earlier, marked);
    assert(later ==> before);
}

}
