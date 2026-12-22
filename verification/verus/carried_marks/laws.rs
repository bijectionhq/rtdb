// When a commit folds a pending witness (Lean `RTDB.Writer.FoldedCount`).
use crate::carried_marks::covers;
use vstd::{array::array_as_slice, prelude::*};

verus! {

/// A witness that no entry carries stays pending over every commit.
pub fn an_uncarried_witness_stays(first: u64, last: u64) {
    let none: [u64; 0] = [];
    let folded = covers(array_as_slice(&none), first, last);
    assert(!folded);
}

/// The commit of an entry that carries the witness folds it.
pub fn the_carrying_entry_folds(at: u64, first: u64, last: u64)
    requires first <= at <= last,
{
    let marks = [at];
    let folded = covers(array_as_slice(&marks), first, last);
    assert(marks@[0] == at);
    assert(folded);
}

/// A range that ends before it starts folds nothing.
pub fn an_empty_range_folds_nothing(marks: &[u64], first: u64, last: u64)
    requires last < first,
{
    let folded = covers(marks, first, last);
    assert(!folded);
}

}
