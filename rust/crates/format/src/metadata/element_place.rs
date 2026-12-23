//! Where a leaf holds the summary of a column's elements, or that its stored places cannot be trusted.
//!
//! A stored place counts summaries of the whole file, and `base` is the place of the leaf's first one. A writer puts the
//! summary of a column directly behind that of its last child. In a file whose places are all moved by one distance the last
//! child stands elsewhere, so [`element_place`] answers nothing there. `verification/verus/element_place` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The kind of element that covers all of them: a column that holds both lists and sets has two.
pub open spec fn only_child(list: Option<i32>, set: Option<i32>) -> Option<i32> {
    match (list, set) {
        (Some(child), None) => Some(child),
        (None, Some(child)) => Some(child),
        _ => None,
    }
}

}

/// A place of the file as a place of the leaf that starts at `base`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if base <= place { Some((place - base) as usize) } else { None::<usize> }),
))]
fn within_leaf(place: i32, base: usize) -> Option<usize> {
    if place < 0 { return None; }
    let place = place as usize;
    if place < base { None } else { Some(place - base) }
}

/// The place in the leaf of the element summary of the column at `position`, whose greatest child place is `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match only_child(list, set) {
        Some(child) if last - base + 1 == position && base <= child => Some((child - base) as usize),
        _ => None::<usize>,
    }),
))]
pub fn element_place(position: usize, base: usize, last: i32, list: Option<i32>, set: Option<i32>) -> Option<usize> {
    let child = match (list, set) {
        (Some(child), None) => child,
        (None, Some(child)) => child,
        _ => return None,
    };
    match within_leaf(last, base) {
        Some(last) if last + 1 == position => within_leaf(child, base),
        _ => None,
    }
}
