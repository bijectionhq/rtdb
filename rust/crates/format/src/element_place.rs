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
        Some(child) if base <= last && last - base + 1 == position && base <= child => Some((child - base) as usize),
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

/// The place in the file of the summary at `index` of a leaf that starts at `base`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(place) ==> place == index + base,
    out is Some <==> index <= i32::MAX && index + base <= i32::MAX,
    base >= 0 ==> (out is Some <==> index + base <= i32::MAX),
))]
pub fn file_place(index: usize, base: i32) -> Option<i32> {
    match i32::try_from(index) { Ok(index) => index.checked_add(base), Err(_) => None }
}

/// Recover a writer's page-local index from the file place returned by [`file_place`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 0 <= place - base <= i32::MAX,
    out matches Some(index) ==> index + base == place,
))]
pub(crate) fn summary_index(place: i32, base: i32) -> Option<usize> {
    let index = place.checked_sub(base)?;
    if index < 0 { None } else { Some(index as usize) }
}

/// How far the summaries of a leaf move that starts at `base` in one file and at `to` in another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i32::MIN <= to - base,
    out matches Some(distance) ==> distance == to - base,
))]
pub fn leaf_distance(base: usize, to: i32) -> Option<i32> {
    let base = match i64::try_from(base) { Ok(base) => base, Err(_) => return None };
    let distance = match (to as i64).checked_sub(base) { Some(distance) => distance, None => return None };
    if distance < i32::MIN as i64 { None } else { Some(distance as i32) }
}

/// A child place after its leaf moved. A place that the first file states outside of the leaf stays outside of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> i32::MIN <= child + distance <= i32::MAX,
    out matches Some(moved) ==> moved == child + distance,
))]
pub fn moved_child(child: i32, distance: i32) -> Option<i32> { child.checked_add(distance) }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_child_keeps_its_place_in_a_leaf_that_moves() {
        let distance = leaf_distance(10, 3).unwrap();
        assert_eq!((distance, moved_child(12, distance), moved_child(9, distance)), (-7, Some(5), Some(2)));
        assert_eq!(element_place(3, 10, 12, Some(11), None), element_place(3, 3, 5, Some(4), None));
        assert_eq!(element_place(3, 3, 5, Some(2), None), None, "a place outside of its leaf answers in neither file");
        assert_eq!((leaf_distance(usize::MAX, 0), moved_child(i32::MAX, 1)), (None, None));
    }

    #[test]
    fn a_place_past_the_index_width_is_refused() {
        assert_eq!((file_place(4, 3), file_place(4, i32::MAX - 4)), (Some(7), Some(i32::MAX)));
        assert_eq!(summary_index(i32::MAX, i32::MAX - 4), Some(4));
        assert_eq!(summary_index(3, 4), None);
        assert_eq!(summary_index(i32::MAX, -1), None);
        assert_eq!((file_place(5, i32::MAX - 4), file_place(usize::MAX, 0)), (None, None));
    }
}
