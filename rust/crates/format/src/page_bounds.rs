#![allow(unexpected_cfgs)]

//! How the summary of a page is taken from its cells.
//!
//! A read passes over a page whose summary excludes what it looks for, so a cell that the summary leaves out is a row that
//! vanishes. Every file is summarized here, whether a flush, a merge, a fork, an erase or a repair writes it. A cell that has
//! no place in an order, a NaN, leaves the page without an order, and then nothing is excluded. That a caller gives every cell
//! of its column is read off the code. The Verus area `page_bounds` mounts this file.

#[cfg(verus_keep_ghost)]
use rtdb_value::float_bits::{key_of, nan};
use rtdb_value::float_bits;

use crate::key_bound::ByteBounds;
#[cfg(verus_keep_ghost)]
use crate::key_bound::{encloses, known};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

const NAN: u64 = 0x7ff8_0000_0000_0000;

#[cfg(verus_keep_ghost)]
verus! {

/// The bounds of a byte column hold `value`. Without bounds the column has no value.
pub open spec fn holds_bytes(bounds: Option<(Seq<u8>, Seq<u8>)>, value: Seq<u8>) -> bool {
    bounds matches Some(ends) && encloses(ends, value)
}

/// The bits of `value` lie between the two, in the order of numbers. Next to a NaN nothing is excluded.
pub open spec fn holds_number(bounds: Option<(u64, u64)>, value: u64) -> bool {
    bounds matches Some(ends) && (nan(ends.0) || nan(ends.1)
        || (!nan(value) && key_of(ends.0) <= key_of(value) && key_of(value) <= key_of(ends.1)))
}

pub open spec fn shown(cell: Option<&[u8]>) -> Option<Seq<u8>> {
    match cell { Some(bytes) => Some(bytes@), None => None }
}

/// How many of the rows from `from` up to `to` hold a value.
pub open spec fn present_among(present: Seq<bool>, from: int, to: int) -> nat
    decreases to - from,
{
    if to <= from { 0 } else { present_among(present, from, to - 1) + if present[to - 1] { 1nat } else { 0nat } }
}

/// A count of none leaves no row with a value, and a count of all of them no row without one.
pub proof fn a_count_speaks_of_each_row(present: Seq<bool>, from: int, to: int)
    requires 0 <= from <= to <= present.len(),
    ensures
        present_among(present, from, to) <= to - from,
        present_among(present, from, to) == 0 ==> forall|row: int| from <= row < to ==> !#[trigger] present[row],
        present_among(present, from, to) == to - from ==> forall|row: int| from <= row < to ==> #[trigger] present[row],
    decreases to - from,
{
    if from < to { a_count_speaks_of_each_row(present, from, to - 1); }
}

}

/// The bounds of a byte column once the rows from `from` up to `to` are on the page as well. `cell` gives the value of a row,
/// or None where it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(cells): Ghost<Seq<Option<Seq<u8>>>>
    requires
        from <= to, to <= cells.len(),
        forall|row: usize| from <= row < to ==> #[trigger] call_requires(cell, (row,)),
        forall|row: usize, found: Result<Option<&'a [u8]>, E>| from <= row < to && #[trigger] call_ensures(cell, (row,), found)
            && found is Ok ==> shown(found->Ok_0) == cells[row as int],
    ensures out matches Ok(after) ==> {
        &&& forall|value: Seq<u8>| #[trigger] holds_bytes(known(held), value) ==> holds_bytes(known(after), value)
        &&& forall|row: int| from <= row < to && (#[trigger] cells[row]) is Some ==> holds_bytes(known(after), cells[row]->Some_0)
    },
))]
pub(crate) fn byte_bounds<'a, E, F: Fn(usize) -> Result<Option<&'a [u8]>, E>>(
    held: Option<ByteBounds>, from: usize, to: usize, cell: F,
) -> Result<Option<ByteBounds>, E> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = known(held); }
    let mut after = held;
    let mut row = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= row <= to, to <= cells.len(),
            forall|row: usize| from <= row < to ==> #[trigger] call_requires(cell, (row,)),
            forall|row: usize, found: Result<Option<&'a [u8]>, E>| from <= row < to && #[trigger] call_ensures(cell, (row,), found)
                && found is Ok ==> shown(found->Ok_0) == cells[row as int],
            forall|value: Seq<u8>| #[trigger] holds_bytes(before, value) ==> holds_bytes(known(after), value),
            forall|seen: int| from <= seen < row && (#[trigger] cells[seen]) is Some ==> holds_bytes(known(after), cells[seen]->Some_0),
        decreases to - row,
    ))]
    while row < to {
        let found = match cell(row) { Ok(found) => found, Err(error) => return Err(error) };
        if let Some(value) = found {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost last = known(after); }
            let wider = ByteBounds::with(after, value);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(cells[row as int] == Some(value@));
                assert forall|other: Seq<u8>| #[trigger] holds_bytes(last, other) implies holds_bytes(Some(wider.bounds()), other) by {
                    assert(encloses(last->Some_0, other));
                }
            }
            after = Some(wider);
        }
        row += 1;
    }
    Ok(after)
}

/// The bounds of a column of numbers, as the bits of doubles, once `value` is on the page as well.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    holds_number(Some(out), value),
    forall|other: u64| #[trigger] holds_number(held, other) ==> holds_number(Some(out), other),
))]
fn with_number(held: Option<(u64, u64)>, value: u64) -> (u64, u64) {
    #[cfg(verus_keep_ghost)]
    proof! { assert(0x7ff8_0000_0000_0000u64 & 0x7fff_ffff_ffff_ffff > 0x7ff0_0000_0000_0000) by (bit_vector); }
    if float_bits::is_nan(value) { return (NAN, NAN); }
    let Some((least, most)) = held else { return (value, value); };
    if float_bits::is_nan(least) || float_bits::is_nan(most) { return (NAN, NAN); }
    let word = float_bits::key(value);
    (
        if word < float_bits::key(least) { value } else { least },
        if float_bits::key(most) < word { value } else { most },
    )
}

/// The bounds of a column of numbers once the rows from `from` up to `to` are on the page as well. `cell` gives the bits of
/// the double of a row, or None where it has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(cells): Ghost<Seq<Option<u64>>>
    requires
        from <= to, to <= cells.len(),
        forall|row: usize| from <= row < to ==> #[trigger] call_requires(cell, (row,)),
        forall|row: usize, found: Result<Option<u64>, E>| from <= row < to && #[trigger] call_ensures(cell, (row,), found)
            && found is Ok ==> found->Ok_0 == cells[row as int],
    ensures out matches Ok(after) ==> {
        &&& forall|value: u64| #[trigger] holds_number(held, value) ==> holds_number(after, value)
        &&& forall|row: int| from <= row < to && (#[trigger] cells[row]) is Some ==> holds_number(after, cells[row]->Some_0)
    },
))]
pub(crate) fn number_bounds<E, F: Fn(usize) -> Result<Option<u64>, E>>(
    held: Option<(u64, u64)>, from: usize, to: usize, cell: F,
) -> Result<Option<(u64, u64)>, E> {
    let mut after = held;
    let mut row = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= row <= to, to <= cells.len(),
            forall|row: usize| from <= row < to ==> #[trigger] call_requires(cell, (row,)),
            forall|row: usize, found: Result<Option<u64>, E>| from <= row < to && #[trigger] call_ensures(cell, (row,), found)
                && found is Ok ==> found->Ok_0 == cells[row as int],
            forall|value: u64| #[trigger] holds_number(held, value) ==> holds_number(after, value),
            forall|seen: int| from <= seen < row && (#[trigger] cells[seen]) is Some ==> holds_number(after, cells[seen]->Some_0),
        decreases to - row,
    ))]
    while row < to {
        let found = match cell(row) { Ok(found) => found, Err(error) => return Err(error) };
        if let Some(value) = found { after = Some(with_number(after, value)); }
        row += 1;
    }
    Ok(after)
}

/// How many of the rows from `from` up to `to` hold a value. A reader takes a count of none for a column without values, and a
/// count of all of them for one without a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(present): Ghost<Seq<bool>>
    requires
        from <= to, to <= present.len(),
        forall|row: usize| from <= row < to ==> #[trigger] call_requires(is_present, (row,)),
        forall|row: usize, found: Result<bool, E>| from <= row < to && #[trigger] call_ensures(is_present, (row,), found)
            && found is Ok ==> found->Ok_0 == present[row as int],
    ensures out matches Ok(count) ==> count == present_among(present, from as int, to as int),
))]
pub(crate) fn count_present<E, F: Fn(usize) -> Result<bool, E>>(from: usize, to: usize, is_present: F) -> Result<usize, E> {
    let mut count = 0usize;
    let mut row = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= row <= to, to <= present.len(),
            forall|row: usize| from <= row < to ==> #[trigger] call_requires(is_present, (row,)),
            forall|row: usize, found: Result<bool, E>| from <= row < to && #[trigger] call_ensures(is_present, (row,), found)
                && found is Ok ==> found->Ok_0 == present[row as int],
            count == present_among(present, from as int, row as int),
            count <= row - from,
        decreases to - row,
    ))]
    while row < to {
        let found = match is_present(row) { Ok(found) => found, Err(error) => return Err(error) };
        if found { count += 1; }
        row += 1;
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn numbers(cells: &[Option<f64>]) -> Option<(f64, f64)> {
        let bounds = number_bounds(None, 0, cells.len(), |row| Ok::<_, ()>(cells[row].map(f64::to_bits))).unwrap();
        bounds.map(|(least, most)| (f64::from_bits(least), f64::from_bits(most)))
    }

    #[test]
    fn a_nan_leaves_a_column_without_an_order_wherever_it_stands() {
        assert_eq!(numbers(&[Some(2.0), None, Some(-1.0), Some(f64::INFINITY)]), Some((-1.0, f64::INFINITY)));
        assert_eq!(numbers(&[None, None]), None);
        for cells in [[Some(f64::NAN), Some(1.0)], [Some(1.0), Some(f64::NAN)], [Some(f64::NAN), None]] {
            let (least, most) = numbers(&cells).unwrap();
            assert!(least.is_nan() && most.is_nan(), "{cells:?}");
        }
    }

    #[test]
    fn a_long_key_stands_within_the_bounds_of_its_page() {
        let long = [b'k'; 100];
        let cells: [Option<&[u8]>; 4] = [Some(b"m"), None, Some(&long), Some(b"a")];
        let bounds = byte_bounds(None, 0, cells.len(), |row| Ok::<_, ()>(cells[row])).unwrap().unwrap();
        assert_eq!(bounds.parts(), (&b"a"[..], &b"m"[..]));
        let bounds = byte_bounds(None, 2, 3, |row| Ok::<_, ()>(cells[row])).unwrap().unwrap();
        assert!(crate::key_bound::byte_bounds_contain(bounds.parts(), &long));
        assert_eq!(byte_bounds(None, 1, 2, |row| Ok::<_, ()>(cells[row])), Ok(None));
    }

    #[test]
    fn a_count_leaves_out_only_the_rows_without_a_value() {
        assert_eq!(count_present(1, 4, |row| Ok::<_, ()>(row != 2)), Ok(2));
    }
}
