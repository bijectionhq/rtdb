// What the step of the hash keeps apart.

use crate::{family::family, hash_step::combine, tree::{Node, Shape}};
use vstd::prelude::*;

verus! {

/// A sliced list generates one leaf request per position, all within its own offset interval.
fn each_member_names_its_own_row<T>(source: &T, first: usize, end: usize, index: usize) {
    let parent = family(source, first, end);
    if index < parent.count() {
        let child = parent.member(index);
        assert(first + index < end);
        assert(parent.tree().members[index as int].head == (source, Some((first + index) as usize)));
        assert(child.tree().head == (source, Some((first + index) as usize)));
        let grandchildren = child.count();
        assert(grandchildren == 0);
    }
}

/// Equal members give equal hashes, and another last member gives another hash.
fn the_last_member_counts(current: u32, left: u32, right: u32) {
    let (a, b) = (combine(current, left), combine(current, right));
    assert((a == b) == (left == right));
}

}
