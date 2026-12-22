//! An exact sum depends on the signed contributors that it took, and on nothing else. The laws join the steps of
//! `exact_sum/state.rs` over a list of contributors.

use crate::production::{a_state_holds_its_totals, LinearSum, Tally};
use vstd::prelude::*;

verus! {

pub enum Contributor {
    Integer(i64),
    /// The bits of a double.
    Float(u64),
}

pub open spec fn one(change: (Contributor, i64)) -> Tally {
    match change.0 {
        Contributor::Integer(value) => Tally::of_integer(value as int, change.1 as int),
        Contributor::Float(bits) => Tally::of_float(bits, change.1 as int),
    }
}

/// What the changes add up to.
pub open spec fn tally(changes: Seq<(Contributor, i64)>) -> Tally
    decreases changes.len(),
{
    if changes.len() == 0 { Tally::none() } else { tally(changes.drop_last()).plus(one(changes.last())) }
}

/// EXACT-SUM-1: the tally of two parts is the sum of theirs.
pub proof fn parts_add_up(left: Seq<(Contributor, i64)>, right: Seq<(Contributor, i64)>)
    ensures tally(left + right) == tally(left).plus(tally(right)),
    decreases right.len(),
{
    if right.len() == 0 {
        assert(left + right =~= left);
    } else {
        assert((left + right).drop_last() =~= left + right.drop_last());
        parts_add_up(left, right.drop_last());
    }
}

/// EXACT-SUM-2: two neighbours may change places. So may any two changes, one step at a time.
pub proof fn order_is_free(front: Seq<(Contributor, i64)>, a: (Contributor, i64), b: (Contributor, i64), back: Seq<(Contributor, i64)>)
    ensures tally(front.push(a).push(b) + back) == tally(front.push(b).push(a) + back),
{
    parts_add_up(front.push(a).push(b), back);
    parts_add_up(front.push(b).push(a), back);
    assert(front.push(a).push(b).drop_last() =~= front.push(a));
    assert(front.push(b).push(a).drop_last() =~= front.push(b));
    assert(front.push(a).drop_last() =~= front);
    assert(front.push(b).drop_last() =~= front);
}

/// EXACT-SUM-3: a state that took the changes one by one stands for their tally.
pub fn a_state_stands_for_its_changes(changes: &[(Contributor, i64)]) -> (out: LinearSum)
    ensures out.stands(tally(changes@)),
{
    let mut state = LinearSum::empty();
    let mut at = 0usize;
    while at < changes.len()
        invariant
            at <= changes@.len(),
            state.stands(tally(changes@.take(at as int))),
        decreases changes@.len() - at,
    {
        proof {
            assert(changes@.take(at + 1).drop_last() =~= changes@.take(at as int));
            assert(changes@.take(at + 1).last() == changes@[at as int]);
        }
        match changes[at].0 {
            Contributor::Integer(value) => state.add_integer(value, changes[at].1),
            Contributor::Float(bits) => state.add_bits(bits, changes[at].1),
        }
        at += 1;
    }
    proof { assert(changes@.take(at as int) =~= changes@); }
    state
}

/// EXACT-SUM-4: the merge of two states stands for the changes of both, as one state that took them all does. Where the
/// totals fit, it holds the totals themselves.
pub fn a_merge_stands_for_both(left: LinearSum, right: &LinearSum, first: Ghost<Seq<(Contributor, i64)>>, second: Ghost<Seq<(Contributor, i64)>>)
    -> (out: LinearSum)
    requires left.stands(tally(first@)), right.stands(tally(second@)),
    ensures
        out.stands(tally(first@ + second@)),
        tally(first@ + second@).fits() ==> out.counted() == tally(first@ + second@).contributors
            && out.whole() == tally(first@ + second@).integer,
{
    let mut out = left;
    out.merge(right);
    proof {
        parts_add_up(first@, second@);
        if tally(first@ + second@).fits() { a_state_holds_its_totals(out, tally(first@ + second@)); }
    }
    out
}

}
