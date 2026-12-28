//! A page of integer cells compared in one pass, 64 rows to a word.
//!
//! The bit of a row is what the comparison says of that row alone, in the words of `rtdb_storage_encoding::flat_truth`, so a page and a
//! row cannot disagree. Which rows are null is not asked here: `TruthRows::compared` makes those unknown, whatever their
//! cells hold. Timestamps of one unit are counts, and compare as the integers that they are.
//! `verification/verus/flat_truth` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::flat_truth;

use crate::truth_rows::{Admits, decided_words, packed};
// The names under which a call with a ghost argument reaches the two.
#[cfg(verus_keep_ghost)]
use crate::truth_rows::{_VERUS_VERIFIED_decided_words, _VERUS_VERIFIED_packed};

#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::flat_truth::{Flat, placed};
#[cfg(verus_keep_ghost)]
use rtdb_scalar::word_bits::{bit, needed, one};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the comparison admits the order of two integers.
pub open spec fn taken(admits: Admits, left: i64, right: i64) -> bool {
    admits.takes(placed(Flat::Integer(left as int), Flat::Integer(right as int)))
}

}

/// One word of [`integers_against`]: the rows from `start` up to `end`. Its cells are one slice, so that the loop over them
/// has no other exit.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < end <= cells@.len(), end - start <= 64,
    ensures forall|j: int| 0 <= j < 64 ==>
        #[trigger] one(out, j) == (start + j < end && taken(admits, cells@[start + j], literal)),
))]
fn packed_against(cells: &[i64], start: usize, end: usize, literal: i64, admits: Admits) -> u64 {
    let part = &cells[start..end];
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires at < part@.len(),
            ensures yes == taken(admits, part@[at as int], literal),
        ))]
        |at: usize| -> bool { admits.admits(flat_truth::integers(part[at], literal)) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| taken(admits, part@[at as int], literal)) }
    let word = packed(part.len(), test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < 64 implies
            #[trigger] one(word, j) == (start + j < end && taken(admits, cells@[start + j], literal)) by {
            if start + j < end { assert(part@[(j as usize) as int] == cells@[start + j]); }
        }
    }
    word
}

/// The rows whose cell stands against `literal` in an order that `admits` takes. A refused `pulse` ends the scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(cells@.len() as int)
        &&& forall|at: int| 0 <= at < cells@.len() ==> #[trigger] bit(words@, at) == taken(admits, cells@[at], literal)
    },
))]
pub fn integers_against<E, P: Fn() -> Result<(), E>>(
    cells: &[i64], literal: i64, admits: Admits, pulse: P,
) -> Result<Vec<u64>, E> {
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires start < end <= cells@.len(), end - start <= 64,
            ensures forall|j: int| 0 <= j < 64 ==>
                #[trigger] one(word, j) == (start + j < end && taken(admits, cells@[start + j], literal)),
        ))]
        |start: usize, end: usize| -> u64 { packed_against(cells, start, end, literal, admits) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| taken(admits, cells@[at as int], literal)) }
    let words = decided_words(cells.len(), pack, pulse);
    words
}

/// One word of [`integers_beside`].
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start < end <= left@.len(), left@.len() == right@.len(), end - start <= 64,
    ensures forall|j: int| 0 <= j < 64 ==>
        #[trigger] one(out, j) == (start + j < end && taken(admits, left@[start + j], right@[start + j])),
))]
fn packed_beside(left: &[i64], right: &[i64], start: usize, end: usize, admits: Admits) -> u64 {
    let (one_side, other) = (&left[start..end], &right[start..end]);
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(yes =>
            requires at < one_side@.len(), one_side@.len() == other@.len(),
            ensures yes == taken(admits, one_side@[at as int], other@[at as int]),
        ))]
        |at: usize| -> bool { admits.admits(flat_truth::integers(one_side[at], other[at])) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| taken(admits, one_side@[at as int], other@[at as int])) }
    let word = packed(one_side.len(), test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < 64 implies
            #[trigger] one(word, j) == (start + j < end && taken(admits, left@[start + j], right@[start + j])) by {
            if start + j < end {
                assert(one_side@[(j as usize) as int] == left@[start + j]);
                assert(other@[(j as usize) as int] == right@[start + j]);
            }
        }
    }
    word
}

/// The rows whose cell on the left stands against the one on the right in an order that `admits` takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left@.len() == right@.len(), call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(left@.len() as int)
        &&& forall|at: int| 0 <= at < left@.len() ==> #[trigger] bit(words@, at) == taken(admits, left@[at], right@[at])
    },
))]
pub fn integers_beside<E, P: Fn() -> Result<(), E>>(
    left: &[i64], right: &[i64], admits: Admits, pulse: P,
) -> Result<Vec<u64>, E> {
    let pack = {
        #[cfg_attr(verus_keep_ghost, verus_spec(word =>
            requires start < end <= left@.len(), left@.len() == right@.len(), end - start <= 64,
            ensures forall|j: int| 0 <= j < 64 ==>
                #[trigger] one(word, j) == (start + j < end && taken(admits, left@[start + j], right@[start + j])),
        ))]
        |start: usize, end: usize| -> u64 { packed_beside(left, right, start, end, admits) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|at: usize| taken(admits, left@[at as int], right@[at as int])) }
    let words = decided_words(left.len(), pack, pulse);
    words
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_scalar::truth::{Relation, compared};

    #[test]
    fn a_page_of_integers_compares_as_its_rows() {
        let left: Vec<i64> = (0..131).map(|row| [i64::MIN, -1, 0, 7, i64::MAX][row % 5]).collect();
        let right: Vec<i64> = (0..131).map(|row| [i64::MAX, 7, 0, -1][row % 4]).collect();
        let pulse = || Ok::<(), ()>(());
        for relation in [Relation::Eq, Relation::NotEq, Relation::Lt, Relation::LtEq, Relation::Gt, Relation::GtEq] {
            let admits = Admits::of(relation);
            let row = |a: i64, b: i64| compared(relation, Some(a.cmp(&b).into())) == Some(true);
            let bit = |words: &[u64], at: usize| (words[at / 64] >> (at % 64)) & 1 == 1;
            let against = integers_against(&left, 0, admits, pulse).unwrap();
            let beside = integers_beside(&left, &right, admits, pulse).unwrap();
            assert_eq!((against.len(), beside.len()), (3, 3));
            for at in 0..left.len() {
                assert_eq!(bit(&against, at), row(left[at], 0), "{relation:?} {at}");
                assert_eq!(bit(&beside, at), row(left[at], right[at]), "{relation:?} {at}");
            }
        }
        assert_eq!(integers_against(&left, 0, Admits::of(Relation::Eq), || Err("stopped")), Err("stopped"));
    }
}
