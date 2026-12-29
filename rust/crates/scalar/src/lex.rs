#![allow(unexpected_cfgs)]

//! Lexicographic byte order used for primary keys and retry slots.
//!
//! Every proof over [`before`] takes its order facts from here: `order` for two keys, `transitive`, `chained`, `leads` and
//! `trails` for three, and `shifted` for keys behind one prefix. None of these has a quantifier in its statement, so a
//! proof names the lemma where it needs it and nothing is instantiated behind its back.

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn shared(a: Seq<u8>, b: Seq<u8>, stop: int) -> bool {
    0 <= stop <= a.len() && stop <= b.len()
        && forall|i: int| 0 <= i < stop ==> a[i] == b[i]
}

pub open spec fn smaller(a: Seq<u8>, b: Seq<u8>, i: int) -> bool {
    if i == a.len() {
        i < b.len()
    } else {
        i < b.len() && a[i] < b[i]
    }
}

pub open spec fn before(a: Seq<u8>, b: Seq<u8>) -> bool {
    exists|i: int| #[trigger] shared(a, b, i) && smaller(a, b, i)
}

pub proof fn first_difference(a: Seq<u8>, b: Seq<u8>, i: int)
    requires
        shared(a, b, i),
        i == a.len() || i == b.len() || a[i] != b[i],
    ensures before(a, b) == smaller(a, b, i),
{
    if before(a, b) {
        let j = choose|j: int| #[trigger] shared(a, b, j) && smaller(a, b, j);
        if j < i { assert(a[j] == b[j]); }
        if i < j { assert(a[i] == b[i]); }
        assert(i == j);
    }
}

pub proof fn transitive(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires before(a, b), before(b, c),
    ensures before(a, c),
{
    let i = choose|i: int| #[trigger] shared(a, b, i) && smaller(a, b, i);
    let j = choose|j: int| #[trigger] shared(b, c, j) && smaller(b, c, j);
    let k = if i < j { i } else { j };
    assert forall|n: int| 0 <= n < k implies a[n] == c[n] by {
        assert(a[n] == b[n] && b[n] == c[n]);
    }
    assert(shared(a, c, k));
    if i < j { assert(b[i] == c[i]); }
    if j < i { assert(a[j] == b[j]); }
    assert(smaller(a, c, k));
}

/// `a <= b <= c`.
pub proof fn chained(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires !before(b, a), !before(c, b),
    ensures !before(c, a),
{
    order(a, b);
    if a != b && before(c, a) { transitive(c, a, b); }
}

/// `a < b <= c`.
pub proof fn leads(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires before(a, b), !before(c, b),
    ensures before(a, c), a != c,
{
    order(b, c);
    if b != c { transitive(a, b, c); }
    order(a, c);
}

/// `a <= b < c`.
pub proof fn trails(a: Seq<u8>, b: Seq<u8>, c: Seq<u8>)
    requires !before(b, a), before(b, c),
    ensures before(a, c), a != c,
{
    order(a, b);
    if a != b { transitive(a, b, c); }
    order(a, c);
}

/// What precedes two keys in both does not change their order.
pub proof fn shifted(prefix: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
    ensures before(prefix + a, prefix + b) == before(a, b),
{
    let (x, y) = (prefix + a, prefix + b);
    let n = prefix.len() as int;
    if before(a, b) {
        let i = choose|i: int| #[trigger] shared(a, b, i) && smaller(a, b, i);
        assert forall|j: int| 0 <= j < n + i implies x[j] == y[j] by {
            if j >= n { assert(x[j] == a[j - n] && y[j] == b[j - n]); }
        }
        assert(shared(x, y, n + i));
        assert(smaller(x, y, n + i));
    }
    if before(x, y) {
        let i = choose|i: int| #[trigger] shared(x, y, i) && smaller(x, y, i);
        if i < n { assert(x[i] == prefix[i] && y[i] == prefix[i]); }
        assert forall|j: int| 0 <= j < i - n implies a[j] == b[j] by {
            assert(x[n + j] == y[n + j]);
        }
        assert(shared(a, b, i - n));
        assert(smaller(a, b, i - n));
    }
}

/// The order of all bytes but the last decides.
pub proof fn before_extends(a: Seq<u8>, b: Seq<u8>)
    requires a.len() == b.len(), a.len() > 0, before(a.drop_last(), b.drop_last()),
    ensures before(a, b),
{
    let (x, y) = (a.drop_last(), b.drop_last());
    let i = choose|i: int| #[trigger] shared(x, y, i) && smaller(x, y, i);
    assert forall|n: int| 0 <= n < i implies a[n] == b[n] by { assert(x[n] == y[n]); }
    assert(x[i] == a[i] && y[i] == b[i]);
    assert(shared(a, b, i) && smaller(a, b, i));
}

proof fn compare_at(a: Seq<u8>, b: Seq<u8>, i: int)
    requires shared(a, b, i),
    ensures
        before(a, b) == (a != b && !before(b, a)),
        before(b, a) == (a != b && !before(a, b)),
    decreases a.len() - i,
{
    if i < a.len() && i < b.len() && a[i] == b[i] {
        assert(shared(a, b, i + 1));
        compare_at(a, b, i + 1);
    } else {
        first_difference(a, b, i);
        first_difference(b, a, i);
        if i == a.len() && i == b.len() { assert(a =~= b); }
    }
}

pub proof fn order(a: Seq<u8>, b: Seq<u8>)
    ensures
        before(a, b) == (a != b && !before(b, a)),
        before(b, a) == (a != b && !before(a, b)),
{
    compare_at(a, b, 0);
}

/// The byte order read one byte at a time: Lean `RTDB.Query.Relational.bytesBefore` (link area `lex_order`).
/// `before_is_precedes` proves it is `before`, so the order that `compare` and every comparator proved against
/// `before` decide is the Lean one.
#[verifier::opaque]
// lean-link: lex_order = RTDB.Query.Relational.bytesBefore
pub open spec fn precedes(a: Seq<u8>, b: Seq<u8>) -> bool
    decreases a.len(),
{
    if a.len() == 0 {
        b.len() > 0
    } else if b.len() == 0 {
        false
    } else {
        (a[0] as int) < (b[0] as int) || (a[0] == b[0] && precedes(a.drop_first(), b.drop_first()))
    }
}

// lean-link: lex_order
pub open spec fn below_stop(key: Seq<u8>, stop: Option<Seq<u8>>) -> bool {
    match stop {
        Some(end) => precedes(key, end),
        None => true,
    }
}

/// A point touch includes the left endpoint and excludes the right one.
// lean-link: lex_order = RTDB.Read.Changes.contains
pub open spec fn selects_key(start: Seq<u8>, stop: Option<Seq<u8>>, key: Seq<u8>) -> bool {
    !precedes(key, start) && below_stop(key, stop)
}

/// Each start must fall strictly below the opposite stop.
// lean-link: lex_order = RTDB.Read.Changes.intersects
pub open spec fn crosses_ranges(
    left: Seq<u8>, left_stop: Option<Seq<u8>>, right: Seq<u8>, right_stop: Option<Seq<u8>>,
) -> bool {
    below_stop(right, left_stop) && below_stop(left, right_stop)
}

pub proof fn before_is_precedes(a: Seq<u8>, b: Seq<u8>)
    ensures before(a, b) == precedes(a, b),
    decreases a.len(),
{
    reveal(precedes);
    if a.len() == 0 || b.len() == 0 || a[0] != b[0] {
        assert(shared(a, b, 0));
        first_difference(a, b, 0);
    } else {
        let (x, y) = (a.drop_first(), b.drop_first());
        before_is_precedes(x, y);
        if before(a, b) {
            let i = choose|i: int| #[trigger] shared(a, b, i) && smaller(a, b, i);
            assert(i != 0);
            assert forall|n: int| 0 <= n < i - 1 implies x[n] == y[n] by {
                assert(a[n + 1] == b[n + 1]);
            }
            assert(shared(x, y, i - 1));
            assert(smaller(x, y, i - 1));
        }
        if before(x, y) {
            let j = choose|j: int| #[trigger] shared(x, y, j) && smaller(x, y, j);
            assert forall|n: int| 0 <= n < j + 1 implies a[n] == b[n] by {
                if n > 0 {
                    assert(x[n - 1] == y[n - 1]);
                }
            }
            assert(shared(a, b, j + 1));
            assert(smaller(a, b, j + 1));
        }
    }
}

}

/// A proper prefix sorts before its extensions, even when the next byte is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out == Ordering::Less) == before(left@, right@),
        (out == Ordering::Greater) == before(right@, left@),
        (out == Ordering::Equal) == (left@ == right@),
))]
pub fn compare(left: &[u8], right: &[u8]) -> Ordering {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant shared(left@, right@, i as int),
        decreases left@.len() - i,
    ))]
    while i < left.len() && i < right.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! {
                first_difference(left@, right@, i as int);
                first_difference(right@, left@, i as int);
            }
            return left[i].cmp(&right[i]);
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        first_difference(left@, right@, i as int);
        first_difference(right@, left@, i as int);
        if left@.len() == right@.len() { assert(left@ =~= right@); }
    }
    left.len().cmp(&right.len())
}
