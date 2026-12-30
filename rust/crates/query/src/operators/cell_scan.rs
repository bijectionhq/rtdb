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

use super::truth_rows::{Admits, decided_words, packed};
// The names under which a call with a ghost argument reaches the two.
#[cfg(verus_keep_ghost)]
use super::truth_rows::{_VERUS_VERIFIED_decided_words, _VERUS_VERIFIED_packed};

#[cfg(verus_keep_ghost)]
use super::truth_rows::{RowModel, packs_rows, tests_rows};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::{bit, needed, one};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type CellTest<C> = spec_fn(C) -> bool;
pub type PairTest<C> = spec_fn(C, C) -> bool;

pub open spec fn tests_cells<C, T: Fn(C) -> bool>(test: T, means: CellTest<C>) -> bool {
    forall|cell: C, yes: bool| #[trigger] call_ensures(test, (cell,), yes) ==> yes == means(cell)
}

pub open spec fn tests_pairs<C, T: Fn(C, C) -> bool>(test: T, means: PairTest<C>) -> bool {
    forall|a: C, b: C, yes: bool| #[trigger] call_ensures(test, (a, b), yes) ==> yes == means(a, b)
}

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
    requires
        start < end <= cells@.len(), end - start <= 64,
        forall|cell: C| #[trigger] call_requires(*test, (cell,)),
    ensures
        forall|means: CellTest<C>| #[trigger] tests_cells(*test, means) ==>
            forall|j: int| 0 <= j < 64 ==> #[trigger] one(out, j) == (start + j < end && means(cells@[start + j])),
))]
fn word_of_cells<C: Copy, T: Fn(C) -> bool>(cells: &[C], test: &T, start: usize, end: usize) -> u64 {
    let part = &cells[start..end];
    let ask = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires
                at < part@.len(),
                forall|cell: C| #[trigger] call_requires(*test, (cell,)),
            ensures forall|means: CellTest<C>| #[trigger] tests_cells(*test, means) ==> yes == means(part@[at as int]),
        ))]
        |at: usize| -> bool { test(part[at]) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_at: usize| false) }
    let word = packed(part.len(), ask);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|means: CellTest<C>| #[trigger] tests_cells(*test, means) implies
            forall|j: int| 0 <= j < 64 ==> #[trigger] one(word, j) == (start + j < end && means(cells@[start + j])) by {
            let m = |at: usize| means(part@[at as int]);
            assert(tests_rows(ask, m));
            assert forall|j: int| 0 <= j < 64 implies
                #[trigger] one(word, j) == (start + j < end && means(cells@[start + j])) by {
                if start + j < end { assert(part@[(j as usize) as int] == cells@[start + j]); }
            }
        }
    }
    word
}

/// The rows whose cell `test` answers yes for. A refused `pulse` ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|cell: C| #[trigger] call_requires(test, (cell,)),
        call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(cells@.len() as int)
        &&& forall|means: CellTest<C>| #[trigger] tests_cells(test, means) ==>
            forall|at: int| 0 <= at < cells@.len() ==> #[trigger] bit(words@, at) == means(cells@[at])
    },
))]
pub fn cells_where<C: Copy, E, T: Fn(C) -> bool, P: Fn() -> Result<(), E>>(
    cells: &[C], test: T, pulse: P,
) -> Result<Vec<u64>, E> {
    let test = &test;
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires
                start < end <= cells@.len(), end - start <= 64,
                forall|cell: C| #[trigger] call_requires(*test, (cell,)),
            ensures forall|means: CellTest<C>| #[trigger] tests_cells(*test, means) ==>
                forall|j: int| 0 <= j < 64 ==>
                    #[trigger] one(word, j) == (start + j < end && means(cells@[start + j])),
        ))]
        |start: usize, end: usize| -> u64 {
            let word = word_of_cells(cells, test, start, end);
            word
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|means: CellTest<C>| #[trigger] tests_cells(*test, means) implies
            packs_rows(pack, |at: usize| means(cells@[at as int])) by {}
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_at: usize| false) }
    let words = decided_words(cells.len(), pack, pulse);
    words
}

/// One word of [`pairs_where`]: the rows from `start` up to `end`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        start < end <= left@.len(), end - start <= 64,
        left@.len() == right@.len(),
        forall|a: C, b: C| #[trigger] call_requires(*test, (a, b)),
    ensures
        forall|means: PairTest<C>| #[trigger] tests_pairs(*test, means) ==>
            forall|j: int| 0 <= j < 64 ==>
                #[trigger] one(out, j) == (start + j < end && means(left@[start + j], right@[start + j])),
))]
fn word_of_pairs<C: Copy, T: Fn(C, C) -> bool>(left: &[C], right: &[C], test: &T, start: usize, end: usize) -> u64 {
    let (one_side, other) = (&left[start..end], &right[start..end]);
    let ask = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires
                at < one_side@.len(), one_side@.len() == other@.len(),
                forall|a: C, b: C| #[trigger] call_requires(*test, (a, b)),
            ensures forall|means: PairTest<C>| #[trigger] tests_pairs(*test, means) ==>
                yes == means(one_side@[at as int], other@[at as int]),
        ))]
        |at: usize| -> bool { test(one_side[at], other[at]) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_at: usize| false) }
    let word = packed(one_side.len(), ask);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|means: PairTest<C>| #[trigger] tests_pairs(*test, means) implies
            forall|j: int| 0 <= j < 64 ==>
                #[trigger] one(word, j) == (start + j < end && means(left@[start + j], right@[start + j])) by {
            let m = |at: usize| means(one_side@[at as int], other@[at as int]);
            assert(tests_rows(ask, m));
            assert forall|j: int| 0 <= j < 64 implies
                #[trigger] one(word, j) == (start + j < end && means(left@[start + j], right@[start + j])) by {
                if start + j < end {
                    assert(one_side@[(j as usize) as int] == left@[start + j]);
                    assert(other@[(j as usize) as int] == right@[start + j]);
                }
            }
        }
    }
    word
}

/// The rows whose two cells, one of each column, `test` answers yes for. A refused `pulse` ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        left@.len() == right@.len(),
        forall|a: C, b: C| #[trigger] call_requires(test, (a, b)),
        call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(left@.len() as int)
        &&& forall|means: PairTest<C>| #[trigger] tests_pairs(test, means) ==>
            forall|at: int| 0 <= at < left@.len() ==> #[trigger] bit(words@, at) == means(left@[at], right@[at])
    },
))]
pub fn pairs_where<C: Copy, E, T: Fn(C, C) -> bool, P: Fn() -> Result<(), E>>(
    left: &[C], right: &[C], test: T, pulse: P,
) -> Result<Vec<u64>, E> {
    let test = &test;
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires
                start < end <= left@.len(), end - start <= 64,
                left@.len() == right@.len(),
                forall|a: C, b: C| #[trigger] call_requires(*test, (a, b)),
            ensures forall|means: PairTest<C>| #[trigger] tests_pairs(*test, means) ==>
                forall|j: int| 0 <= j < 64 ==>
                    #[trigger] one(word, j) == (start + j < end && means(left@[start + j], right@[start + j])),
        ))]
        |start: usize, end: usize| -> u64 {
            let word = word_of_pairs(left, right, test, start, end);
            word
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|means: PairTest<C>| #[trigger] tests_pairs(*test, means) implies
            packs_rows(pack, |at: usize| means(left@[at as int], right@[at as int])) by {}
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_at: usize| false) }
    let words = decided_words(left.len(), pack, pulse);
    words
}

/// One word of [`rows_where`]: the rows from `start` up to `end`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        start < end <= len, end - start <= 64,
        forall|row: usize| row < len ==> #[trigger] call_requires(*test, (row,)),
    ensures
        forall|means: RowModel| #[trigger] tests_rows(*test, means) ==>
            forall|j: int| 0 <= j < 64 ==> #[trigger] one(out, j) == (start + j < end && means((start + j) as usize)),
))]
fn word_of_rows<T: Fn(usize) -> bool>(len: usize, test: &T, start: usize, end: usize) -> u64 {
    let ask = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires
                at < end - start, end <= len,
                forall|row: usize| row < len ==> #[trigger] call_requires(*test, (row,)),
            ensures forall|means: RowModel| #[trigger] tests_rows(*test, means) ==> yes == means((start + at) as usize),
        ))]
        |at: usize| -> bool { test(start + at) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_at: usize| false) }
    let word = packed(end - start, ask);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|means: RowModel| #[trigger] tests_rows(*test, means) implies
            forall|j: int| 0 <= j < 64 ==> #[trigger] one(word, j) == (start + j < end && means((start + j) as usize)) by {
            let m = |at: usize| means((start + at) as usize);
            assert(tests_rows(ask, m));
            assert forall|j: int| 0 <= j < 64 implies
                #[trigger] one(word, j) == (start + j < end && means((start + j) as usize)) by {
                if start + j < end { assert(start + (j as usize) == start + j); }
            }
        }
    }
    word
}

/// The rows that `test` answers yes for, where it is asked for a row by its number. A refused `pulse` ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|row: usize| row < len ==> #[trigger] call_requires(test, (row,)),
        call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(len as int)
        &&& forall|means: RowModel| #[trigger] tests_rows(test, means) ==>
            forall|at: int| 0 <= at < len ==> #[trigger] bit(words@, at) == means(at as usize)
    },
))]
pub fn rows_where<E, T: Fn(usize) -> bool, P: Fn() -> Result<(), E>>(
    len: usize, test: T, pulse: P,
) -> Result<Vec<u64>, E> {
    let test = &test;
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires
                start < end <= len, end - start <= 64,
                forall|row: usize| row < len ==> #[trigger] call_requires(*test, (row,)),
            ensures forall|means: RowModel| #[trigger] tests_rows(*test, means) ==>
                forall|j: int| 0 <= j < 64 ==>
                    #[trigger] one(word, j) == (start + j < end && means((start + j) as usize)),
        ))]
        |start: usize, end: usize| -> u64 {
            let word = word_of_rows(len, test, start, end);
            word
        }
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|means: RowModel| #[trigger] tests_rows(*test, means) implies packs_rows(pack, means) by {}
    }
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|_at: usize| false) }
    let words = decided_words(len, pack, pulse);
    words
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use {rtdb_storage_encoding::order::TotalF64, rtdb_scalar::truth::{Relation, compared}};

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
