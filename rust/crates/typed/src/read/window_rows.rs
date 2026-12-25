//! What one window of a page over rows tells, and in which turn.
//!
//! A source reads the keys of a window in the order of the walk, and the staged rows of the reader join them. A window takes
//! the staged rows up to its end and leaves the later ones to the next, so each staged row joins one window. [`in_walk`] then
//! holds the whole batch to the order of the page: a cursor names a place in that order, and a row that stood out of its turn,
//! or twice, would be lost or shown again behind it.
//!
//! The Verus area is `window_rows`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::{algebra::cut, lex};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use crate::{key_walk, primary_order::primary_cmp};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::{key_walk::leads, primary_order::{Coordinate, precedes_in}};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub type KeyBytes<T> = spec_fn(T) -> Seq<u8>;

pub open spec fn stand(row: (&[u8], i64)) -> Coordinate { (row.0@, row.1) }

/// Each row comes before the ones after it.
pub open spec fn walked(reverse: bool, rows: Seq<(&[u8], i64)>) -> bool {
    forall|i: int, j: int| 0 <= i < j < rows.len() ==>
        precedes_in(reverse, stand(#[trigger] rows[i]), stand(#[trigger] rows[j]))
}

proof fn before_the_next(reverse: bool, a: Coordinate, b: Coordinate, c: Coordinate)
    requires precedes_in(reverse, a, b), precedes_in(reverse, b, c),
    ensures precedes_in(reverse, a, c),
{
    let (x, z) = if reverse { (c.0, a.0) } else { (a.0, c.0) };
    if a.0 != b.0 && b.0 != c.0 { lex::transitive(x, b.0, z); }
}

/// No slice of a row stands twice in a batch that is in its order.
pub proof fn a_batch_tells_a_slice_once(reverse: bool, rows: Seq<(&[u8], i64)>, i: int, j: int)
    requires walked(reverse, rows), 0 <= i < j < rows.len(),
    ensures stand(rows[i]) != stand(rows[j]),
{
    assert(precedes_in(reverse, stand(rows[i]), stand(rows[j])));
    lex::order(rows[i].0@, rows[i].0@);
}

/// A window that ends at `end` takes the key: the walk has met it by then. `whole` says that it holds `end` itself.
pub open spec fn taken(reverse: bool, end: Seq<u8>, whole: bool, key: Seq<u8>) -> bool {
    !leads(reverse, end, key) && (whole || key != end)
}

/// The keys ascend. Slices of one row have one key.
pub open spec fn ascending<T>(rows: Seq<T>, of: spec_fn(T) -> Seq<u8>) -> bool {
    forall|i: int, j: int| 0 <= i < j < rows.len() ==> !lex::before(of(#[trigger] rows[j]), of(#[trigger] rows[i]))
}

/// The keys that a window takes are a first part of the ascending keys, and those that a descending one leaves are.
proof fn a_window_cuts_once(reverse: bool, end: Seq<u8>, whole: bool, low: Seq<u8>, high: Seq<u8>)
    requires !lex::before(high, low), taken(reverse, end, whole, high) != reverse,
    ensures taken(reverse, end, whole, low) != reverse,
{
    lex::order(low, high);
    lex::order(low, end);
    lex::order(high, end);
    if low != high {
        if lex::before(end, low) { lex::transitive(end, low, high); }
        if lex::before(high, end) { lex::transitive(low, high, end); }
    }
}

pub open spec fn total_key<T, K: Fn(&T) -> Vec<u8>>(key: K) -> bool {
    &&& forall|row: &T| #[trigger] call_requires(key, (row,))
    &&& forall|row: &T, a: Vec<u8>, b: Vec<u8>|
        #[trigger] call_ensures(key, (row,), a) && #[trigger] call_ensures(key, (row,), b) ==> a@ == b@
}

pub open spec fn key_of<T, K: Fn(&T) -> Vec<u8>>(key: K) -> KeyBytes<T> {
    |row: T| choose|bytes: Seq<u8>| exists|v: Vec<u8>| call_ensures(key, (&row,), v) && v@ == bytes
}

proof fn total_key_projects<T, K: Fn(&T) -> Vec<u8>>(key: K)
    requires total_key(key),
    ensures
        forall|row: &T, said: Vec<u8>| #[trigger] call_ensures(key, (row,), said) ==> said@ == key_of(key)(*row),
{
    assert forall|row: &T, said: Vec<u8>| #[trigger] call_ensures(key, (row,), said)
        implies said@ == key_of(key)(*row) by {
        assert(exists|v: Vec<u8>| call_ensures(key, (row,), v) && v@ == said@);
        assert(exists|b: Seq<u8>| exists|v: Vec<u8>| call_ensures(key, (row,), v) && v@ == b);
        let c = key_of(key)(*row);
        let v0 = choose|v: Vec<u8>| call_ensures(key, (row,), v) && v@ == c;
        assert(call_ensures(key, (row,), v0));
    }
}

}

/// Whether the rows of a batch, each by its key and the start of its slice, stand in the order of the page and none twice.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == walked(reverse, rows@)))]
pub(super) fn in_walk(reverse: bool, rows: &[(&[u8], i64)]) -> bool {
    let mut next = 1;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            1 <= next, next <= rows@.len() || rows@.len() == 0,
            forall|i: int, j: int| 0 <= i < j < next && j < rows@.len() ==>
                precedes_in(reverse, stand(#[trigger] rows@[i]), stand(#[trigger] rows@[j])),
        decreases rows@.len() - next,
    ))]
    while next < rows.len() {
        let (key, from) = rows[next - 1];
        let (after, start) = rows[next];
        let follows = matches!(primary_cmp(reverse, key, from, (after, Some(start))), Ordering::Less);
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(follows == precedes_in(reverse, stand(rows@[next - 1]), stand(rows@[next as int])));
            if follows {
                assert forall|i: int| 0 <= i < next implies
                    precedes_in(reverse, stand(#[trigger] rows@[i]), stand(rows@[next as int])) by {
                    if i < next - 1 {
                        before_the_next(reverse, stand(rows@[i]), stand(rows@[next - 1]), stand(rows@[next as int]));
                    }
                }
            }
        }
        if !follows { return false; }
        next += 1;
    }
    true
}

/// The staged rows that a window takes, and those that it leaves to the next one. The window ends at `end`, which it holds
/// where it is `whole`. Both parts keep the ascending order of `rows`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires total_key(key),
    ensures
        (if reverse { out.1@ + out.0@ } else { out.0@ + out.1@ }) == rows@,
        ascending(rows@, key_of(key)) ==> {
            &&& forall|i: int| 0 <= i < out.0@.len() ==> taken(reverse, end@, whole, key_of(key)(#[trigger] out.0@[i]))
            &&& forall|i: int| 0 <= i < out.1@.len() ==> !taken(reverse, end@, whole, key_of(key)(#[trigger] out.1@[i]))
        },
))]
pub(super) fn split_staged<'a, T, K: Fn(&T) -> Vec<u8>>(
    rows: &'a [T], reverse: bool, end: &[u8], whole: bool, key: K,
) -> (&'a [T], &'a [T]) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost of = key_of(key); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { total_key_projects(key); }
    // The rows of the first part, which a descending walk meets last.
    let first = {
        #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
            ensures out == (taken(reverse, end@, whole, of(*row)) != reverse)
        ))]
        |row: &T| -> bool {
            let held = key(row);
            let takes = key_walk::settled(reverse, end, held.as_slice())
                && (whole || !matches!(lex::compare(held.as_slice(), end), Ordering::Equal));
            takes != reverse
        }
    };
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost leading = |row: T| taken(reverse, end@, whole, of(row)) != reverse; }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        if ascending(rows@, of) {
            assert forall|i: int, j: int| 0 <= i < j < rows@.len() && leading(#[trigger] rows@[j]) implies
                leading(#[trigger] rows@[i]) by {
                a_window_cuts_once(reverse, end@, whole, of(rows@[i]), of(rows@[j]));
            }
            assert(cut::descends(rows@, leading, 0, rows@.len() as int));
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_with! { Ghost(leading) }
    let at = cut::partition_point(rows, first);
    let (low, high) = rows.split_at(at);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(low@ + high@ =~= rows@);
        if ascending(rows@, of) {
            assert forall|i: int| 0 <= i < low@.len() implies leading(#[trigger] low@[i]) by { assert(low@[i] == rows@[i]); }
            assert forall|i: int| 0 <= i < high@.len() implies !leading(#[trigger] high@[i]) by {
                assert(high@[i] == rows@[at + i]);
            }
        }
    }
    if reverse { (high, low) } else { (low, high) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_batch_out_of_turn_or_with_a_slice_twice_is_found() {
        let (a, b): (&[u8], &[u8]) = (b"a", b"b");
        assert!(in_walk(false, &[]));
        assert!(in_walk(false, &[(a, 1), (a, 2), (b, 0)]));
        assert!(in_walk(true, &[(b, 0), (a, 1), (a, 2)]));
        assert!(!in_walk(false, &[(b, 0), (a, 1)]));
        assert!(!in_walk(true, &[(b, 0), (a, 2), (a, 1)]));
        assert!(!in_walk(false, &[(a, 1), (a, 1)]));
    }

    #[test]
    fn a_window_takes_the_staged_rows_up_to_its_end() {
        let rows = [b"a", b"b", b"b", b"c"];
        let split = |reverse, whole| {
            let (taken, left) = split_staged(&rows, reverse, b"b", whole, |row| row.to_vec());
            (taken.len(), left.len())
        };
        assert_eq!([split(false, true), split(false, false)], [(3, 1), (1, 3)]);
        assert_eq!([split(true, true), split(true, false)], [(3, 1), (1, 3)]);
        assert_eq!(split_staged(&rows, true, b"b", true, |row| row.to_vec()).0[0], b"b");
    }
}
