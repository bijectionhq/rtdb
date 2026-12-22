//! An exact sum depends on the signed contributors that it took, and on nothing else. The laws join the steps of
//! `exact_sum/state.rs` over a list of contributors, and give `answer.rs` its premise.

use crate::answer::cancels;
use crate::float_bits::{field_of, fraction_of, magnitude_of, place_of, scaled_of, significand_of};
use crate::float_bits::scale_pow2;
use crate::state::{a_state_holds_its_totals, exponent, finite, mantissa, negative, shift, units, LinearSum, Tally};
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
    reveal_with_fuel(tally, 4);
    assert(front.push(a).push(b).drop_last() =~= front.push(a));
    assert(front.push(b).push(a).drop_last() =~= front.push(b));
    reveal_with_fuel(tally, 3);
    assert(front.push(a).drop_last() =~= front);
    assert(front.push(b).drop_last() =~= front);
    assert(tally(front.push(a).push(b)) == tally(front.push(b).push(a)));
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

/// EXACT-SUM-5: what a finite double adds is its value, as every other rule about binary64 reads it.
pub proof fn units_are_the_value(bits: u64)
    requires finite(bits),
    ensures units(bits) == scaled_of(bits),
{
    let (sign, hidden) = (0x8000_0000_0000_0000u64, 0x10_0000_0000_0000u64);
    let size = if bits >= sign { (bits - sign) as u64 } else { bits };
    assert(bits >> 63 != 0 <==> bits >= sign) by (bit_vector) requires sign == 0x8000_0000_0000_0000u64;
    assert((bits >> 52) & 0x7ff == size / hidden && bits & 0xf_ffff_ffff_ffff == size % hidden) by (bit_vector)
        requires sign == 0x8000_0000_0000_0000u64, hidden == 0x10_0000_0000_0000u64, size == if bits >= sign { sub(bits, sign) } else { bits };
    assert((bits & 0xf_ffff_ffff_ffff) | 0x10_0000_0000_0000 == add(bits & 0xf_ffff_ffff_ffff, 0x10_0000_0000_0000)) by (bit_vector);
    assert(magnitude_of(bits) == size);
    assert(field_of(bits) == exponent(bits));
    assert(fraction_of(bits) == size % hidden);
    assert(significand_of(bits) == mantissa(bits));
    assert(place_of(bits) == shift(bits));
    scale_pow2(shift(bits));
}

/// Every contributor is present: nothing in the list is a retraction.
pub open spec fn present(rows: Seq<(Contributor, i64)>) -> bool {
    forall|at: int| 0 <= at < rows.len() ==> (#[trigger] rows[at]).1 > 0
}

/// EXACT-SUM-6: signed changes that add up to rows which are present give a multiset, and where no double is present the
/// doubles that came and went cancelled. This is the premise of every answer (`answer::cancels`).
pub proof fn present_rows_cancel(rows: Seq<(Contributor, i64)>)
    requires present(rows),
    ensures
        tally(rows).is_multiset(),
        cancels(tally(rows)),
        tally(rows).floats == 0 ==> tally(rows).contributors >= 0,
        rows.len() > 0 ==> tally(rows).contributors > 0,
    decreases rows.len(),
{
    if rows.len() > 0 {
        let front = rows.drop_last();
        assert forall|at: int| 0 <= at < front.len() implies (#[trigger] front[at]).1 > 0 by { assert(front[at] == rows[at]); }
        present_rows_cancel(front);
        assert(rows.last() == rows[rows.len() - 1]);
    }
}

/// EXACT-SUM-7: a table's sum follows its rows. The state took the changes, the changes add up to the present rows, and so
/// it stands for those rows.
pub proof fn changes_stand_for_the_rows(state: LinearSum, changes: Seq<(Contributor, i64)>, rows: Seq<(Contributor, i64)>)
    requires state.stands(tally(changes)), tally(changes) == tally(rows), present(rows),
    ensures state.stands(tally(rows)), cancels(tally(changes)), tally(changes).is_multiset(),
{
    present_rows_cancel(rows);
}

}
