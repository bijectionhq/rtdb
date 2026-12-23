//! The keys that the comparisons on one column leave of an ordered index.
//!
//! A comparison cuts the column's keys before or after its value ([`lower_cut`], [`upper_cut`]). A conjunction keeps the
//! keys above every lower cut and below every upper one, so [`of`] holds exactly the present values that satisfy each
//! comparison (Lean `RTDB.Query.IndexBounds.window_exact` with `Exact.both`). `<>` cuts nothing and stays a residual. An
//! absent value satisfies no comparison, so a window with a cut holds none.
//!
//! Lean `RTDB.Read.OrderedPostings.a_seek_loses_no_row` joins this with what the writes post: a served seek finds each
//! visible row that the filter selects (link area `ordered_postings`).
//!
//! [`under`] places the window behind the values that an equality prefix fixes, and never reaches past them.

#![allow(unexpected_cfgs)]

use rtdb_value::index_key::{KeyRange, RangeCut, Scalar, append_scalar, lower_cut, successor, upper_cut};
use rtdb_value::truth::Relation;

use crate::key_walk::narrow;

#[cfg(verus_keep_ghost)]
use crate::key_walk::{bytes, holds as spans};
#[cfg(verus_keep_ghost)]
use rtdb_value::index_key::{
    Key, below_successor, code, cuts_answer, extends, extension_is_not_before, has_successor, key, key_before, placed,
    successor_spec, tag,
};
#[cfg(verus_keep_ghost)]
use rtdb_value::lex;
#[cfg(verus_keep_ghost)]
use rtdb_value::truth::{Order, holds};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Where a stored value lies against the value of a comparison, in key order.
pub open spec fn compared(held: Key, value: Key) -> Order {
    if key_before(held, value) { Order::Less } else if held == value { Order::Equal } else { Order::Greater }
}

/// What a comparison leaves of a column, from the order of the stored value to its bound: the values it holds for, and
/// every value where it is `<>`, which cuts nothing.
// lean-link: ordered_postings = RTDB.Read.OrderedPostings.leaves
pub open spec fn leaves(relation: Relation, order: Order) -> bool {
    match relation {
        Relation::NotEq => true,
        _ => holds(relation, order),
    }
}

/// The comparison leaves the stored value in the window.
pub open spec fn admitted(term: (Relation, Scalar<'_>), held: Key) -> bool {
    leaves(term.0, compared(held, key(term.1)))
}

/// Each of the first `n` comparisons leaves the stored value in the window.
pub open spec fn admitted_by(terms: Seq<(Relation, Scalar<'_>)>, n: int, held: Key) -> bool {
    forall|t: int| 0 <= t < n ==> admitted(#[trigger] terms[t], held)
}

/// One of the first `n` comparisons cuts.
pub open spec fn cut_by(terms: Seq<(Relation, Scalar<'_>)>, n: int) -> bool {
    exists|t: int| 0 <= t < n && !((#[trigger] terms[t]).0 is NotEq)
}

/// Where a stored key that starts with `held` lies against the two edges of `value`.
proof fn beside(value: Key, held: Key, tail: Seq<u8>)
    ensures
        lex::before(code(held) + tail, code(value)) == key_before(held, value),
        lex::before(code(held) + tail, successor_spec(code(value))) == (held == value || key_before(held, value)),
        held == value ==> !key_before(held, value),
{
    let none = Seq::<u8>::empty();
    placed(none, value, held, tail);
    assert(none + code(value) =~= code(value));
    assert(none + code(held) + tail =~= code(held) + tail);
}

/// What precedes two keys in both does not change their order.
proof fn shifted(prefix: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
    ensures lex::before(prefix + a, prefix + b) == lex::before(a, b),
{
    let (x, y) = (prefix + a, prefix + b);
    let n = prefix.len() as int;
    if lex::before(a, b) {
        let i = choose|i: int| #[trigger] lex::shared(a, b, i) && lex::smaller(a, b, i);
        assert forall|j: int| 0 <= j < n + i implies x[j] == y[j] by {
            if j >= n { assert(x[j] == a[j - n] && y[j] == b[j - n]); }
        }
        assert(lex::shared(x, y, n + i));
        assert(lex::smaller(x, y, n + i));
    }
    if lex::before(x, y) {
        let i = choose|i: int| #[trigger] lex::shared(x, y, i) && lex::smaller(x, y, i);
        if i < n { assert(x[i] == prefix[i] && y[i] == prefix[i]); }
        assert forall|j: int| 0 <= j < i - n implies a[j] == b[j] by {
            assert(x[n + j] == y[n + j]);
        }
        assert(lex::shared(a, b, i - n));
        assert(lex::smaller(a, b, i - n));
    }
}

}

/// The key at which a cut beside `value` lies, or none where the comparison does not limit this end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match cut {
        RangeCut::Nowhere => out is None,
        RangeCut::Before => out matches Some(at) && at@ == code(key(value)),
        RangeCut::After => out matches Some(at) && at@ == successor_spec(code(key(value))),
    },
))]
fn edge(cut: RangeCut, value: Scalar<'_>) -> Option<Vec<u8>> {
    if matches!(cut, RangeCut::Nowhere) { return None; }
    let mut at = Vec::new();
    append_scalar(value, &mut at);
    #[cfg(verus_keep_ghost)]
    proof! { assert(at@ =~= code(key(value))); }
    match cut {
        RangeCut::Before => Some(at),
        _ => Some(successor(&at)),
    }
}

/// The part of `range` that one more comparison leaves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|held: Key, tail: Seq<u8>| #[trigger] spans(bytes(out), code(held) + tail)
        == (spans(bytes(range), code(held) + tail) && admitted(term, held)),
))]
fn narrowed(range: KeyRange, term: (Relation, Scalar<'_>)) -> KeyRange {
    let (relation, value) = term;
    #[cfg(verus_keep_ghost)]
    proof! {
        let at = code(key(value));
        assert(at[0] == tag(key(value)));
        has_successor(at, 0);
    }
    let out = narrow(range, edge(lower_cut(relation), value), edge(upper_cut(relation), value));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|held: Key, tail: Seq<u8>| #[trigger] spans(bytes(out), code(held) + tail)
            == (spans(bytes(range), code(held) + tail) && admitted(term, held)) by {
            beside(key(value), held, tail);
            if !(relation is NotEq) { cuts_answer(relation, compared(held, key(value))); }
        }
    }
    out
}

/// The keys of a column, whatever follows them, whose value satisfies every comparison but the `<>` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|held: Key, tail: Seq<u8>| !(held is Null) ==>
            #[trigger] spans(bytes(out), code(held) + tail) == admitted_by(terms@, terms@.len() as int, held),
        cut_by(terms@, terms@.len() as int) ==>
            forall|tail: Seq<u8>| !#[trigger] spans(bytes(out), code(Key::Null) + tail),
))]
pub(super) fn of(terms: &[(Relation, Scalar<'_>)]) -> KeyRange {
    let mut range: KeyRange = (Vec::new(), Vec::new());
    let mut cuts = false;
    let mut index: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            index <= terms@.len(),
            cuts == cut_by(terms@, index as int),
            forall|held: Key, tail: Seq<u8>| #[trigger] spans(bytes(range), code(held) + tail)
                == admitted_by(terms@, index as int, held),
        decreases terms@.len() - index,
    ))]
    while index < terms.len() {
        let term = terms[index];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(term == terms@[index as int]);
            assert forall|held: Key| #[trigger] admitted_by(terms@, index + 1, held)
                == (admitted_by(terms@, index as int, held) && admitted(term, held)) by {}
            if cuts {
                let t = choose|t: int| 0 <= t < index && !((#[trigger] terms@[t]).0 is NotEq);
                assert(!(terms@[t].0 is NotEq));
            }
        }
        range = narrowed(range, term);
        if !matches!(term.0, Relation::NotEq) { cuts = true; }
        index += 1;
    }
    if !cuts { return range; }
    let present = edge(RangeCut::After, Scalar::Null);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|held: Key, tail: Seq<u8>|
            lex::before(#[trigger] (code(held) + tail), successor_spec(code(Key::Null))) == (held is Null) by {
            beside(Key::Null, held, tail);
        }
    }
    narrow(range, present, None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == prefix@ + rest@,
))]
fn joined(prefix: &[u8], rest: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(prefix.len().saturating_add(rest.len()));
    key.extend_from_slice(prefix);
    key.extend_from_slice(rest);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= prefix@ + rest@); }
    key
}

/// The keys that `prefix` begins and that go on with a key of `range`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|rest: Seq<u8>| #[trigger] spans(bytes(out), prefix@ + rest) == spans(bytes(*range), rest),
        forall|key: Seq<u8>| #[trigger] spans(bytes(out), key) ==> extends(key, prefix@),
))]
pub(super) fn under(prefix: &[u8], range: &KeyRange) -> KeyRange {
    let lo = joined(prefix, &range.0);
    let hi = if range.1.is_empty() { successor(prefix) } else { joined(prefix, &range.1) };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|rest: Seq<u8>| #[trigger] spans(bytes((lo, hi)), prefix@ + rest) == spans(bytes(*range), rest) by {
            shifted(prefix@, rest, range.0@);
            shifted(prefix@, rest, range.1@);
            assert(extends(prefix@ + rest, prefix@));
            below_successor(prefix@ + rest, prefix@);
        }
        assert forall|key: Seq<u8>| #[trigger] spans(bytes((lo, hi)), key) implies extends(key, prefix@) by {
            below_successor(key, prefix@);
            assert(extends(lo@, prefix@));
            extension_is_not_before(lo@, prefix@);
            lex::order(lo@, prefix@);
            if lex::before(key, prefix@) && lo@ != prefix@ { lex::transitive(key, prefix@, lo@); }
            if range.1@.len() > 0 {
                assert(extends(hi@, prefix@));
                below_successor(hi@, prefix@);
                if successor_spec(prefix@).len() > 0 { lex::transitive(key, hi@, successor_spec(prefix@)); }
            }
        }
    }
    (lo, hi)
}

#[cfg(test)]
mod tests {
    use rtdb_value::index_key::KeySpan;

    use super::*;

    fn stored(value: Scalar<'_>) -> Vec<u8> {
        let mut key = Vec::new();
        append_scalar(value, &mut key);
        key.extend_from_slice(b"any id");
        key
    }

    #[test]
    fn a_window_holds_the_values_that_satisfy_every_comparison() {
        use Relation::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
        let cases: [(&[(Relation, i64)], &[i64]); 8] = [
            (&[(Gt, 2)], &[3, 4, 5]),
            (&[(GtEq, 2), (Lt, 4)], &[2, 3]),
            (&[(Gt, 1), (Gt, 3), (LtEq, 5)], &[4, 5]),
            (&[(LtEq, 2)], &[1, 2]),
            (&[(Eq, 3)], &[3]),
            (&[(Eq, 3), (Lt, 3)], &[]),
            (&[(NotEq, 3)], &[1, 2, 3, 4, 5]),
            (&[], &[1, 2, 3, 4, 5]),
        ];
        for (terms, kept) in cases {
            let cuts = terms.iter().any(|(relation, _)| *relation != NotEq);
            let window = of(&terms.iter().map(|(relation, value)| (*relation, Scalar::Int64(*value))).collect::<Vec<_>>());
            let held: Vec<i64> = (1..=5).filter(|value| KeySpan::of(&window).holds(&stored(Scalar::Int64(*value)))).collect();
            assert_eq!(held, kept, "{terms:?}");
            assert_eq!(KeySpan::of(&window).holds(&stored(Scalar::Null)), !cuts, "{terms:?}");
        }
    }

    #[test]
    fn a_window_under_a_prefix_never_leaves_it() {
        let window = (b"c".to_vec(), Vec::new());
        assert_eq!(under(b"ab", &window), (b"abc".to_vec(), b"ac".to_vec()));
        assert_eq!(under(b"ab", &(Vec::new(), b"d".to_vec())), (b"ab".to_vec(), b"abd".to_vec()));
        assert_eq!(under(&[0xff], &window), (b"\xffc".to_vec(), Vec::new()));
    }
}
