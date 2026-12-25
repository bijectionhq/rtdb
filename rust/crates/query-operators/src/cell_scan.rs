//! A page of cells tested in one pass, 64 rows to a word.
//!
//! The bit of a row is what the test says of that row's own cell. A caller adds nothing but its test: a comparison, or
//! membership in a list. The cells of a word are one slice, so that the loop over them has no other exit. Which rows are null
//! is not asked here: `TruthRows` makes those unknown, whatever their cells hold.
//!
//! [`double_admitted`] is the test of two doubles, given as bits: SQL compares them by the key relation of their numeric
//! values, so `-0.0 = +0.0`, all NaNs are equal and every one is above infinity.
//!
//! `verification/verus/cell_scan` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::{float_bits, scalar_order};

use crate::truth_rows::{Admits, decided_words, packed};
// The names under which a call with a ghost argument reaches the two.
#[cfg(verus_keep_ghost)]
use crate::truth_rows::{_VERUS_VERIFIED_decided_words, _VERUS_VERIFIED_packed};

#[cfg(verus_keep_ghost)]
use crate::truth_rows::RowModel;
#[cfg(verus_keep_ghost)]
use rtdb_value::word_bits::{bit, needed, one};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type CellTest<C> = spec_fn(C) -> bool;
pub type PairTest<C> = spec_fn(C, C) -> bool;

/// Whether the comparison takes SQL's order of two doubles, given as bits.
pub open spec fn double_taken(admits: Admits, left: u64, right: u64) -> bool {
    admits.takes(scalar_order::key_order(float_bits::numeric_of(left), float_bits::numeric_of(right)))
}

}

/// Whether the comparison takes the order of two doubles, given as bits.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == double_taken(admits, left, right)))]
pub fn double_admitted(admits: Admits, left: u64, right: u64) -> bool {
    admits.admits(scalar_order::floats(float_bits::numeric(left), float_bits::numeric(right)))
}

/// One word of [`cells_where`]: the rows from `start` up to `end`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<CellTest<C>>
    requires
        start < end <= cells@.len(), end - start <= 64,
        forall|cell: C| #[trigger] call_requires(*test, (cell,)),
        forall|cell: C, yes: bool| #[trigger] call_ensures(*test, (cell,), yes) ==> yes == means(cell),
    ensures forall|j: int| 0 <= j < 64 ==> #[trigger] one(out, j) == (start + j < end && means(cells@[start + j])),
))]
fn word_of_cells<C: Copy, T: Fn(C) -> bool>(cells: &[C], test: &T, start: usize, end: usize) -> u64 {
    let part = &cells[start..end];
    let ask = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires
                at < part@.len(),
                forall|cell: C| #[trigger] call_requires(*test, (cell,)),
                forall|cell: C, yes: bool| #[trigger] call_ensures(*test, (cell,), yes) ==> yes == means(cell),
            ensures yes == means(part@[at as int]),
        ))]
        |at: usize| -> bool { test(part[at]) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| means(part@[at as int])) }
    let word = packed(part.len(), ask);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < 64 implies
            #[trigger] one(word, j) == (start + j < end && means(cells@[start + j])) by {
            if start + j < end { assert(part@[(j as usize) as int] == cells@[start + j]); }
        }
    }
    word
}

/// The rows whose cell `test` answers yes for. A refused `pulse` ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<CellTest<C>>
    requires
        forall|cell: C| #[trigger] call_requires(test, (cell,)),
        forall|cell: C, yes: bool| #[trigger] call_ensures(test, (cell,), yes) ==> yes == means(cell),
        call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(cells@.len() as int)
        &&& forall|at: int| 0 <= at < cells@.len() ==> #[trigger] bit(words@, at) == means(cells@[at])
    },
))]
pub fn cells_where<C: Copy, E, T: Fn(C) -> bool, P: Fn() -> Result<(), E>>(
    cells: &[C], test: T, pulse: P,
) -> Result<Vec<u64>, E> {
    let test = &test;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost means_g = Ghost(means); }
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires
                start < end <= cells@.len(), end - start <= 64,
                forall|cell: C| #[trigger] call_requires(*test, (cell,)),
                forall|cell: C, yes: bool| #[trigger] call_ensures(*test, (cell,), yes) ==> yes == (means_g@)(cell),
            ensures forall|j: int| 0 <= j < 64 ==>
                #[trigger] one(word, j) == (start + j < end && (means_g@)(cells@[start + j])),
        ))]
        |start: usize, end: usize| -> u64 {
            #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(means_g@)))]
            let word = word_of_cells(cells, test, start, end);
            word
        }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| means(cells@[at as int])) }
    let words = decided_words(cells.len(), pack, pulse);
    words
}

/// One word of [`pairs_where`]: the rows from `start` up to `end`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<PairTest<C>>
    requires
        start < end <= left@.len(), end - start <= 64,
        left@.len() == right@.len(),
        forall|a: C, b: C| #[trigger] call_requires(*test, (a, b)),
        forall|a: C, b: C, yes: bool| #[trigger] call_ensures(*test, (a, b), yes) ==> yes == means(a, b),
    ensures forall|j: int| 0 <= j < 64 ==>
        #[trigger] one(out, j) == (start + j < end && means(left@[start + j], right@[start + j])),
))]
fn word_of_pairs<C: Copy, T: Fn(C, C) -> bool>(left: &[C], right: &[C], test: &T, start: usize, end: usize) -> u64 {
    let (one_side, other) = (&left[start..end], &right[start..end]);
    let ask = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires
                at < one_side@.len(), one_side@.len() == other@.len(),
                forall|a: C, b: C| #[trigger] call_requires(*test, (a, b)),
                forall|a: C, b: C, yes: bool| #[trigger] call_ensures(*test, (a, b), yes) ==> yes == means(a, b),
            ensures yes == means(one_side@[at as int], other@[at as int]),
        ))]
        |at: usize| -> bool { test(one_side[at], other[at]) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| means(one_side@[at as int], other@[at as int])) }
    let word = packed(one_side.len(), ask);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < 64 implies
            #[trigger] one(word, j) == (start + j < end && means(left@[start + j], right@[start + j])) by {
            if start + j < end {
                assert(one_side@[(j as usize) as int] == left@[start + j]);
                assert(other@[(j as usize) as int] == right@[start + j]);
            }
        }
    }
    word
}

/// The rows whose two cells, one of each column, `test` answers yes for. A refused `pulse` ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<PairTest<C>>
    requires
        left@.len() == right@.len(),
        forall|a: C, b: C| #[trigger] call_requires(test, (a, b)),
        forall|a: C, b: C, yes: bool| #[trigger] call_ensures(test, (a, b), yes) ==> yes == means(a, b),
        call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(left@.len() as int)
        &&& forall|at: int| 0 <= at < left@.len() ==> #[trigger] bit(words@, at) == means(left@[at], right@[at])
    },
))]
pub fn pairs_where<C: Copy, E, T: Fn(C, C) -> bool, P: Fn() -> Result<(), E>>(
    left: &[C], right: &[C], test: T, pulse: P,
) -> Result<Vec<u64>, E> {
    let test = &test;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost means_g = Ghost(means); }
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires
                start < end <= left@.len(), end - start <= 64,
                left@.len() == right@.len(),
                forall|a: C, b: C| #[trigger] call_requires(*test, (a, b)),
                forall|a: C, b: C, yes: bool| #[trigger] call_ensures(*test, (a, b), yes) ==> yes == (means_g@)(a, b),
            ensures forall|j: int| 0 <= j < 64 ==>
                #[trigger] one(word, j) == (start + j < end && (means_g@)(left@[start + j], right@[start + j])),
        ))]
        |start: usize, end: usize| -> u64 {
            #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(means_g@)))]
            let word = word_of_pairs(left, right, test, start, end);
            word
        }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| means(left@[at as int], right@[at as int])) }
    let words = decided_words(left.len(), pack, pulse);
    words
}

/// One word of [`rows_where`]: the rows from `start` up to `end`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<RowModel>
    requires
        start < end <= len, end - start <= 64,
        forall|row: usize| row < len ==> #[trigger] call_requires(*test, (row,)),
        forall|row: usize, yes: bool| #[trigger] call_ensures(*test, (row,), yes) ==> yes == means(row),
    ensures forall|j: int| 0 <= j < 64 ==> #[trigger] one(out, j) == (start + j < end && means((start + j) as usize)),
))]
fn word_of_rows<T: Fn(usize) -> bool>(len: usize, test: &T, start: usize, end: usize) -> u64 {
    let ask = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires
                at < end - start, end <= len,
                forall|row: usize| row < len ==> #[trigger] call_requires(*test, (row,)),
                forall|row: usize, yes: bool| #[trigger] call_ensures(*test, (row,), yes) ==> yes == means(row),
            ensures yes == means((start + at) as usize),
        ))]
        |at: usize| -> bool { test(start + at) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| means((start + at) as usize)) }
    let word = packed(end - start, ask);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < 64 implies
            #[trigger] one(word, j) == (start + j < end && means((start + j) as usize)) by {
            if start + j < end { assert(start + (j as usize) == start + j); }
        }
    }
    word
}

/// The rows that `test` answers yes for, where it is asked for a row by its number. A refused `pulse` ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<RowModel>
    requires
        forall|row: usize| row < len ==> #[trigger] call_requires(test, (row,)),
        forall|row: usize, yes: bool| #[trigger] call_ensures(test, (row,), yes) ==> yes == means(row),
        call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(len as int)
        &&& forall|at: int| 0 <= at < len ==> #[trigger] bit(words@, at) == means(at as usize)
    },
))]
pub fn rows_where<E, T: Fn(usize) -> bool, P: Fn() -> Result<(), E>>(
    len: usize, test: T, pulse: P,
) -> Result<Vec<u64>, E> {
    let test = &test;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost means_g = Ghost(means); }
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires
                start < end <= len, end - start <= 64,
                forall|row: usize| row < len ==> #[trigger] call_requires(*test, (row,)),
                forall|row: usize, yes: bool| #[trigger] call_ensures(*test, (row,), yes) ==> yes == (means_g@)(row),
            ensures forall|j: int| 0 <= j < 64 ==>
                #[trigger] one(word, j) == (start + j < end && (means_g@)((start + j) as usize)),
        ))]
        |start: usize, end: usize| -> u64 {
            #[cfg_attr(verus_keep_ghost, verus_spec(with Ghost(means_g@)))]
            let word = word_of_rows(len, test, start, end);
            word
        }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| means(at)) }
    let words = decided_words(len, pack, pulse);
    words
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_value::{order::TotalF64, truth::{Relation, compared}};

    fn bit(words: &[u64], at: usize) -> bool { (words[at / 64] >> (at % 64)) & 1 == 1 }

    #[test]
    fn the_bit_of_a_row_is_the_answer_for_its_own_cell() {
        let pulse = || Ok::<(), ()>(());
        for len in [0, 1, 63, 64, 65, 200] {
            let left: Vec<usize> = (0..len).map(|row| row * 7 % 5).collect();
            let right: Vec<usize> = (0..len).map(|row| row * 3 % 4).collect();
            let cells = cells_where(&left, |cell| cell == 2, pulse).unwrap();
            let pairs = pairs_where(&left, &right, |a, b| a < b, pulse).unwrap();
            let rows = rows_where(len, |row| left[row] == right[row], pulse).unwrap();
            for words in [&cells, &pairs, &rows] { assert_eq!(words.len(), len.div_ceil(64)); }
            for at in 0..len {
                assert_eq!(bit(&cells, at), left[at] == 2);
                assert_eq!(bit(&pairs, at), left[at] < right[at]);
                assert_eq!(bit(&rows, at), left[at] == right[at]);
            }
        }
        assert_eq!(cells_where(&[1, 2], |_| true, || Err("stopped")), Err("stopped"));
    }

    #[test]
    fn doubles_compare_as_sql_orders_them() {
        let doubles = [f64::NEG_INFINITY, -1.5, -0.0, 0.0, 1.5, f64::INFINITY, f64::NAN, -f64::NAN, f64::from_bits(0x7ff8_0000_0000_0042)];
        for relation in [Relation::Eq, Relation::NotEq, Relation::Lt, Relation::LtEq, Relation::Gt, Relation::GtEq] {
            for left in doubles {
                for right in doubles {
                    let order = TotalF64::new(left).cmp(&TotalF64::new(right));
                    assert_eq!(Some(double_admitted(Admits::of(relation), left.to_bits(), right.to_bits())),
                        compared(relation, Some(order.into())), "{left} {relation:?} {right}");
                }
            }
        }
    }
}
