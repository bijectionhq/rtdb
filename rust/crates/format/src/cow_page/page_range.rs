//! Which rows of a stored page a range of keys needs. Verus area `cow_range`.
//!
//! A page is read by the place of its rows, so the callers hand over how to read a row and keep the arrays.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
use rtdb_value::{algebra::cut, lex_native};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The first and the last key of each row. A leaf row is one key.
pub type Fences = Seq<(Seq<u8>, Seq<u8>)>;

/// Each row's last key is not below its first, and every key of a row is below those of the rows behind it.
pub open spec fn ordered(rows: Fences) -> bool {
    &&& forall|i: int| 0 <= i < rows.len() ==> !lex::before((#[trigger] rows[i]).1, rows[i].0)
    &&& forall|i: int, j: int| 0 <= i < j < rows.len() ==> lex::before((#[trigger] rows[i]).1, (#[trigger] rows[j]).0)
}

pub open spec fn ascending(keys: Seq<Seq<u8>>) -> bool {
    forall|i: int, j: int| 0 <= i < j < keys.len() ==> lex::before(#[trigger] keys[i], #[trigger] keys[j])
}

pub open spec fn within(key: Seq<u8>, start: Seq<u8>, end: Seq<u8>) -> bool {
    !lex::before(key, start) && lex::before(key, end)
}

/// `a < b <= c`.
pub proof fn leads(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires lex::before(a, b), !lex::before(c, b),
    ensures lex::before(a, c),
{
    lex::order(b, c);
    if b != c { lex::transitive(a, b, c); }
}

/// `a <= b < c`.
pub proof fn trails(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires !lex::before(b, a), lex::before(b, c),
    ensures lex::before(a, c),
{
    lex::order(a, b);
    if a != b { lex::transitive(a, b, c); }
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
fn less(left: &[u8], right: &[u8]) -> bool { matches!(lex_native::compare(left, right), Ordering::Less) }

/// Whether the rows of a page are in order. `fences_at` reads the first and the last key of a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(rows): Ghost<Fences>
    requires
        rows.len() == count,
        forall|row: usize| row < count ==> #[trigger] call_requires(fences_at, (row,)),
        forall|row: usize, fences: (&'a [u8], &'a [u8])| row < count && #[trigger] call_ensures(fences_at, (row,), fences)
            ==> fences.0@ == rows[row as int].0 && fences.1@ == rows[row as int].1,
    ensures out == ordered(rows),
))]
pub(super) fn in_order<'a, F: Fn(usize) -> (&'a [u8], &'a [u8])>(count: usize, fences_at: F) -> bool {
    if count == 0 { return true; }
    let (first, last) = fences_at(0);
    if less(last, first) { return false; }
    let mut before = last;
    let mut row = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= row <= count, rows.len() == count, before@ == rows[row - 1].1,
            forall|row: usize| row < count ==> #[trigger] call_requires(fences_at, (row,)),
            forall|row: usize, fences: (&'a [u8], &'a [u8])| row < count && #[trigger] call_ensures(fences_at, (row,), fences)
                ==> fences.0@ == rows[row as int].0 && fences.1@ == rows[row as int].1,
            forall|i: int| 0 <= i < row ==> !lex::before((#[trigger] rows[i]).1, rows[i].0),
            forall|i: int, j: int| 0 <= i < j < row ==> lex::before((#[trigger] rows[i]).1, (#[trigger] rows[j]).0),
        decreases count - row,
    ))]
    while row < count {
        let (first, last) = fences_at(row);
        if less(last, first) || !less(before, first) {
            #[cfg(verus_keep_ghost)]
            proof! {
                if ordered(rows) {
                    assert(!lex::before(rows[row as int].1, rows[row as int].0));
                    assert(lex::before(rows[row - 1].1, rows[row as int].0));
                }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < row + 1
                implies lex::before((#[trigger] rows[i]).1, (#[trigger] rows[j]).0) by {
                if j == row && i < row - 1 {
                    leads(rows[i].1, rows[row - 1].0, rows[row - 1].1);
                    lex::transitive(rows[i].1, rows[row - 1].1, rows[row as int].0);
                }
            }
        }
        before = last;
        row += 1;
    }
    true
}

/// How many keys of a page are below `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(keys): Ghost<Seq<Seq<u8>>>
    requires
        ascending(keys), keys.len() == count,
        forall|row: usize| row < count ==> #[trigger] call_requires(key_at, (row,)),
        forall|row: usize, stored: &'a [u8]| row < count && #[trigger] call_ensures(key_at, (row,), stored)
            ==> stored@ == keys[row as int],
    ensures
        out <= count,
        forall|i: int| 0 <= i < out ==> lex::before(#[trigger] keys[i], key@),
        forall|i: int| out <= i < count ==> !lex::before(#[trigger] keys[i], key@),
))]
fn below<'a, F: Fn(usize) -> &'a [u8] + Copy>(count: usize, key_at: F, key: &[u8]) -> usize {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < count && lex::before(keys[(#[trigger] cut::places(count as int)[j]) as int], key@)
            implies lex::before(keys[(#[trigger] cut::places(count as int)[i]) as int], key@) by {
            let places = cut::places(count as int);
            assert(places[i] == i as usize && places[j] == j as usize);
            assert(lex::before(keys[i], keys[j]));
            lex::transitive(keys[i], keys[j], key@);
        }
    }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held =>
            requires row < count,
            ensures held == lex::before(keys[row as int], key@)
        ))]
        |row: usize| -> bool { less(key_at(row), key) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(|row: usize| lex::before(keys[row as int], key@)) }
    let at = cut::partition_places(0, count, test);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < at implies lex::before(#[trigger] keys[i], key@) by {
            assert(cut::places(count as int)[i] == i as usize);
        }
        assert forall|i: int| at <= i < count implies !lex::before(#[trigger] keys[i], key@) by {
            assert(cut::places(count as int)[i] == i as usize);
        }
    }
    at
}

/// Where the rows of `start..end` begin and end in a leaf of ascending keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(keys): Ghost<Seq<Seq<u8>>>
    requires
        ascending(keys), keys.len() == count,
        forall|row: usize| row < count ==> #[trigger] call_requires(key_at, (row,)),
        forall|row: usize, stored: &'a [u8]| row < count && #[trigger] call_ensures(key_at, (row,), stored)
            ==> stored@ == keys[row as int],
    ensures
        out.0 <= count, out.1 <= count,
        forall|row: int| 0 <= row < count ==> (out.0 <= row < out.1) == within(#[trigger] keys[row], start@, end@),
))]
pub(super) fn rows_in<'a, F: Fn(usize) -> &'a [u8] + Copy>(count: usize, key_at: F, start: &[u8], end: &[u8]) -> (usize, usize) {
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(keys) }
    let first = below(count, key_at, start);
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(keys) }
    let past = below(count, key_at, end);
    (first, past)
}

/// Whether a child whose keys lie from `first` to `last` can hold a key of `start..end`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!lex::before(last@, start@) && lex::before(first@, end@))))]
pub(super) fn reaches(first: &[u8], last: &[u8], start: &[u8], end: &[u8]) -> bool {
    !less(last, start) && less(first, end)
}
