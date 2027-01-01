//! Which rows of a stored page a range of keys needs. Verus area `cow_range`.
//!
//! A page is read by the place of its rows, so the callers hand over how to read a row and keep the arrays.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
use rtdb_storage_encoding::algebra::cut;
use rtdb_value::lex_native;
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

pub open spec fn total_fences<'a, F: Fn(usize) -> (&'a [u8], &'a [u8])>(count: usize, fences_at: F) -> bool {
    &&& forall|row: usize| row < count ==> #[trigger] call_requires(fences_at, (row,))
    &&& forall|row: usize, a: (&'a [u8], &'a [u8]), b: (&'a [u8], &'a [u8])|
        row < count && #[trigger] call_ensures(fences_at, (row,), a) && #[trigger] call_ensures(fences_at, (row,), b)
        ==> a.0@ == b.0@ && a.1@ == b.1@
}

pub open spec fn fences_of<'a, F: Fn(usize) -> (&'a [u8], &'a [u8])>(count: usize, fences_at: F) -> Fences {
    Seq::new(count as nat, |row: int| {
        let f = choose|f: (&'a [u8], &'a [u8])| #[trigger] call_ensures(fences_at, (row as usize,), f);
        (f.0@, f.1@)
    })
}

proof fn total_fences_projects<'a, F: Fn(usize) -> (&'a [u8], &'a [u8])>(count: usize, fences_at: F)
    requires total_fences(count, fences_at),
    ensures
        fences_of(count, fences_at).len() == count,
        forall|row: usize, fences: (&'a [u8], &'a [u8])| row < count && #[trigger] call_ensures(fences_at, (row,), fences)
            ==> fences.0@ == fences_of(count, fences_at)[row as int].0 && fences.1@ == fences_of(count, fences_at)[row as int].1,
{
    let rows = fences_of(count, fences_at);
    assert forall|row: usize, fences: (&'a [u8], &'a [u8])| row < count && #[trigger] call_ensures(fences_at, (row,), fences)
        implies fences.0@ == rows[row as int].0 && fences.1@ == rows[row as int].1 by {
        let f0 = choose|f: (&'a [u8], &'a [u8])| #[trigger] call_ensures(fences_at, (row,), f);
        assert(call_ensures(fences_at, (row,), f0));
    }
}

pub open spec fn total_keys<'a, F: Fn(usize) -> &'a [u8]>(count: usize, key_at: F) -> bool {
    &&& forall|row: usize| row < count ==> #[trigger] call_requires(key_at, (row,))
    &&& forall|row: usize, a: &'a [u8], b: &'a [u8]|
        row < count && #[trigger] call_ensures(key_at, (row,), a) && #[trigger] call_ensures(key_at, (row,), b)
        ==> a@ == b@
}

pub open spec fn keys_of<'a, F: Fn(usize) -> &'a [u8]>(count: usize, key_at: F) -> Seq<Seq<u8>> {
    Seq::new(count as nat, |row: int| {
        let s = choose|s: &'a [u8]| #[trigger] call_ensures(key_at, (row as usize,), s);
        s@
    })
}

proof fn total_keys_projects<'a, F: Fn(usize) -> &'a [u8]>(count: usize, key_at: F)
    requires total_keys(count, key_at),
    ensures
        keys_of(count, key_at).len() == count,
        forall|row: usize, stored: &'a [u8]| row < count && #[trigger] call_ensures(key_at, (row,), stored)
            ==> stored@ == keys_of(count, key_at)[row as int],
{
    let keys = keys_of(count, key_at);
    assert forall|row: usize, stored: &'a [u8]| row < count && #[trigger] call_ensures(key_at, (row,), stored)
        implies stored@ == keys[row as int] by {
        let s0 = choose|s: &'a [u8]| #[trigger] call_ensures(key_at, (row,), s);
        assert(call_ensures(key_at, (row,), s0));
    }
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lex::before(left@, right@)))]
fn less(left: &[u8], right: &[u8]) -> bool { matches!(lex_native::compare(left, right), Ordering::Less) }

/// Whether the rows of a page are in order. `fences_at` reads the first and the last key of a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires total_fences(count, fences_at),
    ensures
        out == ordered(fences_of(count, fences_at)),
        out ==> forall|row: usize| row < count && #[trigger] call_requires(fences_at, (row,))
            ==> exists|f: (&'a [u8], &'a [u8])| #[trigger] call_ensures(fences_at, (row,), f),
))]
pub(super) fn in_order<'a, F: Fn(usize) -> (&'a [u8], &'a [u8])>(count: usize, fences_at: F) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost rows = fences_of(count, fences_at); }
    #[cfg(verus_keep_ghost)]
    proof! { total_fences_projects(count, fences_at); }
    if count == 0 { return true; }
    let (first, last) = fences_at(0);
    if less(last, first) { return false; }
    let mut before = last;
    let mut row = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= row <= count, rows == fences_of(count, fences_at), rows.len() == count, before@ == rows[row - 1].1,
            forall|r: usize| r < count ==> #[trigger] call_requires(fences_at, (r,)),
            forall|r: usize, fences: (&'a [u8], &'a [u8])| r < count && #[trigger] call_ensures(fences_at, (r,), fences)
                ==> fences.0@ == rows[r as int].0 && fences.1@ == rows[r as int].1,
            forall|r: usize| r < row && #[trigger] call_requires(fences_at, (r,))
                ==> exists|f: (&'a [u8], &'a [u8])| #[trigger] call_ensures(fences_at, (r,), f),
            forall|i: int| 0 <= i < row ==> !lex::before((#[trigger] rows[i]).1, rows[i].0),
            forall|i: int, j: int| 0 <= i < j < row ==> lex::before((#[trigger] rows[i]).1, (#[trigger] rows[j]).0),
        decreases count - row,
    ))]
    while row < count {
        let (first, last) = fences_at(row);
        if less(last, first) || !less(before, first) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(fences_at, (row,), (first, last)));
                assert(first@ == rows[row as int].0 && last@ == rows[row as int].1);
                if ordered(rows) {
                    assert(!lex::before(rows[row as int].1, rows[row as int].0));
                    assert(lex::before(rows[row - 1].1, rows[row as int].0));
                }
            }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(fences_at, (row,), (first, last)));
            assert forall|i: int, j: int| 0 <= i < j < row + 1
                implies lex::before((#[trigger] rows[i]).1, (#[trigger] rows[j]).0) by {
                if j == row && i < row - 1 {
                    lex::leads(rows[i].1, rows[row - 1].0, rows[row - 1].1);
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
    requires
        total_keys(count, key_at),
        ascending(keys_of(count, key_at)),
    ensures
        out <= count,
        forall|i: int| 0 <= i < out ==> lex::before(#[trigger] keys_of(count, key_at)[i], key@),
        forall|i: int| out <= i < count ==> !lex::before(#[trigger] keys_of(count, key_at)[i], key@),
))]
pub(super) fn below<'a, F: Fn(usize) -> &'a [u8] + Copy>(count: usize, key_at: F, key: &[u8]) -> usize {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost keys = keys_of(count, key_at); }
    #[cfg(verus_keep_ghost)]
    proof! {
        total_keys_projects(count, key_at);
        assert forall|i: int, j: int| 0 <= i < j < count && lex::before(keys[(#[trigger] cut::places(count as int)[j]) as int], key@)
            implies lex::before(keys[(#[trigger] cut::places(count as int)[i]) as int], key@) by {
            let places = cut::places(count as int);
            assert(places[i] == i as usize && places[j] == j as usize);
            assert(lex::before(keys[i], keys[j]));
            lex::transitive(keys[i], keys[j], key@);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost precedes = |row: usize| lex::before(keys[row as int], key@); }
    let test = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held =>
            requires row < count,
            ensures held == precedes(row)
        ))]
        |row: usize| -> bool { less(key_at(row), key) }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(precedes) }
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
    requires
        total_keys(count, key_at),
        ascending(keys_of(count, key_at)),
    ensures
        out.0 <= count, out.1 <= count,
        forall|row: int| 0 <= row < count ==> (out.0 <= row < out.1) == within(#[trigger] keys_of(count, key_at)[row], start@, end@),
))]
pub(super) fn rows_in<'a, F: Fn(usize) -> &'a [u8] + Copy>(count: usize, key_at: F, start: &[u8], end: &[u8]) -> (usize, usize) {
    let first = below(count, key_at, start);
    let past = below(count, key_at, end);
    (first, past)
}

/// Select exactly the children whose last key reaches the start and whose first key precedes the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        total_keys(count, first_at),
        total_keys(count, last_at),
        ascending(keys_of(count, first_at)),
        ascending(keys_of(count, last_at)),
    ensures
        out.0 <= count, out.1 <= count,
        forall|row: int| 0 <= row < count ==> (out.0 <= row < out.1) == (
            !lex::before(#[trigger] keys_of(count, last_at)[row], start@)
            && lex::before(#[trigger] keys_of(count, first_at)[row], end@)
        ),
))]
pub(super) fn children_in<'a, F: Fn(usize) -> &'a [u8] + Copy, L: Fn(usize) -> &'a [u8] + Copy>(
    count: usize, first_at: F, last_at: L, start: &[u8], end: &[u8],
) -> (usize, usize) {
    let begin = below(count, last_at, start);
    let end = below(count, first_at, end);
    (begin, end)
}

/// Whether a child whose keys lie from `first` to `last` can hold a key of `start..end`.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!lex::before(last@, start@) && lex::before(first@, end@))))]
pub(super) fn reaches(first: &[u8], last: &[u8], start: &[u8], end: &[u8]) -> bool {
    !less(last, start) && less(first, end)
}
