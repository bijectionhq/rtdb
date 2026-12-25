//! Laws of the rows that a write names for the conflict check.

use crate::{id::Iid, index_key::KeySpan, touch::{names_a_key, with_row, RowKey, TableTouch}};
use vstd::prelude::*;

verus! {

pub(crate) open spec fn ordered_key(key: RowKey) -> Seq<u8> {
    match key {
        RowKey::Ordered(bytes) => bytes@,
        RowKey::Unordered | RowKey::Keyless => Seq::empty(),
    }
}

/// An iid follows from its key, so two puts of one row have one key.
pub(crate) open spec fn one_key_a_row(writes: Seq<(Iid, RowKey)>) -> bool {
    forall|i: int, j: int| 0 <= i < writes.len() && 0 <= j < writes.len()
        && (#[trigger] writes[i]).0 == (#[trigger] writes[j]).0 && writes[i].1 is Ordered && writes[j].1 is Ordered
        ==> ordered_key(writes[i].1) == ordered_key(writes[j].1)
}

/// WRITE-TOUCH-1: every row that a write holds is named, whatever the order of its rows, and a range that holds the key of
/// a put finds it. A put whose key has no order reaches every range.
fn no_written_row_is_left_out(writes: Vec<(Iid, RowKey)>) -> (touch: TableTouch)
    requires one_key_a_row(writes@),
    ensures
        touch.stands(),
        forall|j: int| 0 <= j < writes@.len() ==> touch.at().contains_key((#[trigger] writes@[j]).0),
        forall|j: int| 0 <= j < writes@.len() && (#[trigger] writes@[j]).1 is Unordered ==> touch.has_unordered(),
        forall|j: int, span: KeySpan<'_>| 0 <= j < writes@.len() && writes@[j].1 is Ordered
            && #[trigger] span.has(ordered_key((#[trigger] writes@[j]).1)) ==> names_a_key(touch.at(), span),
{
    let ghost all = writes@;
    let mut left = writes;
    let mut touch = TableTouch::none();
    while left.len() > 0
        invariant
            one_key_a_row(all), touch.stands(), left@.len() <= all.len(),
            forall|j: int| 0 <= j < left@.len() ==> left@[j] == #[trigger] all[j],
            forall|j: int| left@.len() <= j < all.len() ==> touch.at().contains_key((#[trigger] all[j]).0),
            forall|j: int| left@.len() <= j < all.len() && (#[trigger] all[j]).1 is Unordered ==> touch.has_unordered(),
            forall|j: int| left@.len() <= j < all.len() && (#[trigger] all[j]).1 is Ordered ==>
                touch.at()[all[j].0] is Some && touch.at()[all[j].0]->0@ == ordered_key(all[j].1),
            forall|iid: Iid| #[trigger] touch.at().contains_key(iid) && touch.at()[iid] is Some ==>
                exists|j: int| left@.len() <= j < all.len() && (#[trigger] all[j]).0 == iid && all[j].1 is Ordered
                    && ordered_key(all[j].1) == touch.at()[iid]->0@,
        decreases left@.len(),
    {
        let ghost before = touch.at();
        let ghost at = left@.len() - 1;
        let row = left.pop();
        assert(row == Some(all[at]));
        if let Some((iid, key)) = row {
            assert(all[at] == (iid, key));
            touch.row(iid, key);
            proof {
                assert(touch.at() == with_row(before, all[at].0, all[at].1));
                assert forall|other: Iid| #[trigger] touch.at().contains_key(other) && touch.at()[other] is Some implies
                    exists|j: int| at <= j < all.len() && (#[trigger] all[j]).0 == other && all[j].1 is Ordered
                        && ordered_key(all[j].1) == touch.at()[other]->0@ by {
                    if before.contains_key(other) && before[other] is Some {
                        let j = choose|j: int| at + 1 <= j < all.len() && (#[trigger] all[j]).0 == other && all[j].1 is Ordered
                            && ordered_key(all[j].1) == before[other]->0@;
                        assert(at <= j < all.len() && all[j].0 == other);
                    } else {
                        assert(all[at].0 == other);
                    }
                }
            }
        }
    }
    proof {
        assert forall|j: int, span: KeySpan<'_>| 0 <= j < all.len() && all[j].1 is Ordered
            && #[trigger] span.has(ordered_key((#[trigger] all[j]).1)) implies names_a_key(touch.at(), span) by {
            assert(touch.at().contains_key(all[j].0));
        }
    }
    touch
}

/// WRITE-TOUCH-2: a row whose value differs after the write is in the touched set, so a read of a row that is not in it
/// answers the same before and after.
fn a_row_that_is_not_reached_reads_the_same<V>(
    writes: Vec<(Iid, RowKey)>, before: Ghost<Map<Iid, V>>, after: Ghost<Map<Iid, V>>, read: Iid,
) -> (reached: bool)
    requires
        one_key_a_row(writes@),
        // The write changes no row but those that it holds.
        forall|iid: Iid| (before@.contains_key(iid) != after@.contains_key(iid) || before@[iid] != after@[iid])
            ==> exists|j: int| 0 <= j < writes@.len() && (#[trigger] writes@[j]).0 == iid,
    ensures !reached ==> before@.contains_key(read) == after@.contains_key(read) && before@[read] == after@[read],
{
    let ghost all = writes@;
    let reached = no_written_row_is_left_out(writes).reaches_row(&read);
    proof {
        let _ = before@[read];
        let _ = after@[read];
        if before@.contains_key(read) != after@.contains_key(read) || before@[read] != after@[read] {
            let j = choose|j: int| 0 <= j < all.len() && (#[trigger] all[j]).0 == read;
            assert(all[j].0 == read);
        }
    }
    reached
}

/// WRITE-TOUCH-3: a write that was moved to a later position names its rows as a write that was decided there.
fn a_moved_write_names_its_new_rows(touch: TableTouch, iid: Iid, key: RowKey) -> (moved: TableTouch)
    requires touch.stands(),
    ensures
        moved.stands(),
        moved.at() == with_row(Map::<Iid, Option<Vec<u8>>>::empty(), iid, key),
        moved.anywhere() == touch.anywhere(),
{
    let mut moved = touch;
    moved.forget_rows();
    moved.row(iid, key);
    moved
}

}
