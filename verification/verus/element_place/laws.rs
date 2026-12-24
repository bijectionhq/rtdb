// What a page skip by the elements of a list relies on.

use crate::element_place::{element_place, leaf_distance, moved_child};
use vstd::prelude::*;

verus! {

/// In a file whose places are right, the answer is the element's own summary, which stands before that of its column.
fn a_right_place_is_found(position: usize, base: usize, last: i32, child: i32)
    requires last == base + position - 1, base <= child <= last,
{
    let list = element_place(position, base, last, Some(child), None);
    let set = element_place(position, base, last, None, Some(child));
    assert(list == set);
    assert(list matches Some(at) && at < position && base + at == child);
}

/// In a file whose places are all moved by one distance, no summary answers, so no other column's summary does.
fn a_moved_place_answers_nothing(position: usize, base: usize, last: i32, list: Option<i32>, set: Option<i32>)
    requires last != base + position - 1,
{
    let out = element_place(position, base, last, list, set);
    assert(out is None);
}

/// Where a column holds both lists and sets, neither summary covers all elements.
fn two_kinds_answer_nothing(position: usize, base: usize, last: i32, list: i32, set: i32) {
    let out = element_place(position, base, last, Some(list), Some(set));
    assert(out is None);
}

/// A leaf that moves to another file answers there with the summary that it answered with before, and with none where it
/// answered with none.
fn a_moved_leaf_answers_the_same(position: usize, base: usize, to: i32, last: i32, child: i32)
    requires 0 <= to,
{
    if let Some(distance) = leaf_distance(base, to) {
        if let (Some(moved_last), Some(moved)) = (moved_child(last, distance), moved_child(child, distance)) {
            let before = element_place(position, base, last, Some(child), None);
            let after = element_place(position, to as usize, moved_last, Some(moved), None);
            assert(moved_last - to == last - base && moved - to == child - base);
            assert(before == after);
        }
    }
}

}
