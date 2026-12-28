// What the step of the hash keeps apart.

use crate::{family::{EntryPart, entry_part, family}, hash_step::combine, tree::{Shape, TreeNode}};
use vstd::prelude::*;

verus! {

fn entry_has_two_ordered_members<T>(source: &T) {
    let parent = family(source, 0, 2);
    let count = parent.count();
    let key = entry_part(0);
    let value = entry_part(1);
    let past = entry_part(count);
    assert(count == 2 && key == Some(EntryPart::Key) && value == Some(EntryPart::Value) && past is None);
}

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
