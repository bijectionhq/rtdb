//! The bags of a live join hold its rows by the bytes that they show, and the contracts of a bag speak of such rows.

use std::collections::BTreeMap;

use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::*};

use crate::{bags::{adjust, copies}, comparison::{comparison, same}, lookup::stands, shown::{Shown, shown_are_ordered}};

verus! {

/// SHOWN-ROWS-1. A bag that is given `left` copies of one row and then `right` copies of another holds the sum under the bytes
/// of the one where both show the same bytes, and otherwise each count under its own. It asks nothing of what a row is.
pub fn a_bag_counts_rows_by_their_bytes<T>(one: Shown<T>, left: i64, other: Shown<T>, right: i64) -> (out: Option<BTreeMap<Shown<T>, i64>>)
    requires left > 0, right > 0,
    ensures
        out is None ==> one.name() == other.name() && left + right > i64::MAX,
        out matches Some(bag) ==> {
            &&& stands(&bag)
            &&& copies(bag@, one) == left + if one.name() == other.name() { right as int } else { 0 }
            &&& copies(bag@, other) == right + if one.name() == other.name() { left as int } else { 0 }
        },
{
    let mut bag: BTreeMap<Shown<T>, i64> = BTreeMap::new();
    let ghost (first, second) = (one, other);
    proof {
        shown_are_ordered::<T>();
        comparison::<Shown<T>>();
        assert(same(first, first) && same(second, second));
        assert(same(first, second) == (first.name() == second.name()));
        assert(same(second, first) == (first.name() == second.name()));
        assert(stands(&bag));
        assert(copies(bag@, first) == 0 && copies(bag@, second) == 0);
    }
    if adjust(&mut bag, one, left).is_err() { return None; }
    if adjust(&mut bag, other, right).is_err() { return None; }
    Some(bag)
}

/// SHOWN-ROWS-2. A row that is kept under some bytes is given back with them, whole.
pub fn a_row_comes_back_with_its_bytes<T>(row: T, bytes: Vec<u8>) -> (out: (T, Vec<u8>))
    ensures out.0 == row, out.1@ == bytes@,
{
    let shown = Shown::new(row, bytes);
    let (held, name) = (shown.held(), shown.bytes());
    assert(*held == row && name@ == bytes@);
    shown.into_parts()
}

/// SHOWN-ROWS-3. `Shown<T>` compares by its bytes alone and ignores `T`, so its order is lawful for every row type.
pub proof fn shown_rows_are_ordered()
    ensures obeys_cmp::<Shown<()>>(),
{
    shown_are_ordered::<()>();
}

}
