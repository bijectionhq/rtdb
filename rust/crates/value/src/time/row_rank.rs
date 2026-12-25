//! Where a stored row stands when the pages of a table are read together: by its row id, then the newest version first, then
//! by the page it lies in. The Verus area `row_heads` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The id as a number, the time of the version, its transaction and ordinal, and three places that tell rows of one version
/// apart: the rank of the source, the row in its page, the page.
pub type RowRank = (u128, i64, (u128, u64), usize, usize, usize);

#[cfg(verus_keep_ghost)]
verus! {

/// `left` is a newer version of the row of `right`.
pub open spec fn newer(left: RowRank, right: RowRank) -> bool {
    left.0 == right.0 && (left.1 > right.1
        || left.1 == right.1 && (left.2.0 > right.2.0 || left.2.0 == right.2.0 && left.2.1 > right.2.1))
}

/// Both are one version of one row.
pub open spec fn one_version(left: RowRank, right: RowRank) -> bool {
    left.0 == right.0 && left.1 == right.1 && left.2.0 == right.2.0 && left.2.1 == right.2.1
}

/// `left` may be read before `right`.
pub open spec fn no_later(left: RowRank, right: RowRank) -> bool {
    left.0 < right.0 || newer(left, right) || one_version(left, right) && (left.3 < right.3
        || left.3 == right.3 && (left.4 < right.4 || left.4 == right.4 && left.5 <= right.5))
}

/// Any two rows compare, the comparison is transitive, and two that stand no later than each other are one row.
pub proof fn one_order(a: RowRank, b: RowRank, c: RowRank)
    ensures
        no_later(a, b) || no_later(b, a),
        no_later(a, b) && no_later(b, a) ==> a == b,
        no_later(a, b) && no_later(b, c) ==> no_later(a, c),
{
}

}

/// Whether `left` has to be read before `right`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !no_later(right, left)))]
pub fn precedes(left: RowRank, right: RowRank) -> bool {
    if left.0 != right.0 { return left.0 < right.0; }
    if left.1 != right.1 { return left.1 > right.1; }
    if left.2.0 != right.2.0 { return left.2.0 > right.2.0; }
    if left.2.1 != right.2.1 { return left.2.1 > right.2.1; }
    if left.3 != right.3 { return left.3 < right.3; }
    if left.4 != right.4 { return left.4 < right.4; }
    left.5 < right.5
}

#[test]
fn the_newest_version_of_the_first_row_is_read_first() {
    let in_order = [(1, 9, (4, 7), 8, 8, 8), (1, 9, (4, 6), 0, 0, 0), (1, 9, (3, 9), 0, 0, 0), (1, 8, (5, 0), 0, 0, 0),
        (1, 8, (5, 0), 0, 0, 1), (1, 8, (5, 0), 0, 1, 0), (1, 8, (5, 0), 1, 0, 0), (2, 99, (9, 9), 0, 0, 0)];
    for (at, left) in in_order.iter().enumerate() {
        for (other, right) in in_order.iter().enumerate() { assert_eq!(precedes(*left, *right), at < other); }
    }
}
