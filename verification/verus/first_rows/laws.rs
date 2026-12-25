//! What a page of first rows says of the rows that it does not hold.

use vstd::{multiset::Multiset, prelude::*};

use crate::first_rows::{Before, firsts, parted};

verus! {

/// A row that was offered and is not held stands behind every held row, and there is one only where the room is full. So the
/// row past the page, if one is held, is the next of the order, and without it nothing is left.
pub(crate) proof fn a_row_that_is_not_held_comes_behind_the_page<T>(before: Before<T>, held: Seq<T>, room: nat, seen: Multiset<T>, row: T)
    requires firsts(before, held, room, seen), seen.count(row) > held.to_multiset().count(row),
    ensures held.len() == room, forall|i: int| 0 <= i < held.len() ==> before(#[trigger] held[i], row),
{
    broadcast use vstd::multiset::group_multiset_properties;
    let gone = choose|gone: Multiset<T>| #[trigger] parted(before, held, gone, seen) && (held.len() < room ==> gone == Multiset::<T>::empty());
    assert(held.to_multiset().add(gone).count(row) == seen.count(row));
    assert(gone.count(row) > 0);
}

}
