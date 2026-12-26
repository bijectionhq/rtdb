//! Composition laws for the decisions of the manifest tree and of the files that hold sketches.

use crate::{sketches_step, tree_step};
use vstd::prelude::*;

verus! {

/// Two keys part at one octet, so a branch over both has one place.
proof fn two_keys_part_once(left: Seq<u8>, right: Seq<u8>, one: int, other: int)
    requires tree_step::parts_at(left, right, one), tree_step::parts_at(left, right, other),
    ensures one == other,
{
    if one < other {
        assert(left[one] == right[one]);
    } else if other < one {
        assert(left[other] == right[other]);
    }
}

/// The octet at which two keys part does not depend on which of them the tree held first.
proof fn keys_part_from_each_other(left: Seq<u8>, right: Seq<u8>, at: int)
    requires tree_step::parts_at(left, right, at),
    ensures tree_step::parts_at(right, left, at),
{
    assert forall|i: int| 0 <= i < at implies #[trigger] right[i] == left[i] by {
        assert(left[i] == right[i]);
    }
}

/// A branch at a bit in which two octets differ has their keys on its two sides.
proof fn a_differing_bit_separates(one: u8, other: u8, bit: u8)
    requires (one ^ other) & (128u8 >> ((bit % 8) as u8)) != 0,
    ensures tree_step::is_set(one, bit) != tree_step::is_set(other, bit),
{
    let place = (bit % 8) as u8;
    assert((one & (128u8 >> place) != 0) != (other & (128u8 >> place) != 0)) by (bit_vector)
        requires (one ^ other) & (128u8 >> place) != 0, place < 8;
}

/// Where the descent ends before a branch, the new branch splits at an earlier bit, so bits only grow downward.
proof fn a_new_branch_stands_above_the_old(split: u8, bit: u8)
    requires !tree_step::descent(Some(split), bit),
    ensures split < bit,
{
}

/// The count of three subtrees does not depend on how the branches join them.
proof fn a_count_ignores_the_shape_of_the_tree(one: usize, two: usize, three: usize)
    ensures
        tree_step::total(tree_step::total(one, two), three) == tree_step::total(one, tree_step::total(two, three)),
        tree_step::total(one, two) == tree_step::total(two, one),
{
}

/// A file no longer than one that memory holds is held too.
proof fn a_shorter_file_fits(short: u64, long: u64)
    requires short <= long, sketches_step::fits(long),
    ensures sketches_step::fits(short),
{
}

}
