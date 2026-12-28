use crate::comparison::{comparison, same};
use crate::shown::{Shown, shown_are_ordered};
use vstd::{laws_cmp::obeys_cmp, prelude::*};

verus! {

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
pub proof fn shown_rows_are_ordered<T>(first: Shown<T>, second: Shown<T>)
    ensures obeys_cmp::<Shown<T>>(), same(first, second) == (first.name() == second.name()),
{
    shown_are_ordered::<T>();
    comparison::<Shown<T>>();
    assert(same(first, second) == (first.name() == second.name()));
}

}
