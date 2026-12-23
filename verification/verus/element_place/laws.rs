// What a page skip by the elements of a list relies on.

use crate::element_place::element_place;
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

}
