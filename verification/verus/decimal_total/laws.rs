//! The outcome of a decimal SUM is a function of the multiset of its rows: the answer and the refusal.

use crate::coefficients::{fits, written, CoefficientSum};
use crate::limbs::{low_is_below_its_place, place};
use vstd::prelude::*;
use vstd::seq_lib::lemma_fold_left_permutation;

verus! {

pub open spec fn adds() -> spec_fn(int, [u64; 4]) -> int { |sum: int, row: [u64; 4]| sum + written(row@, 4) }

/// The exact total of the rows.
pub open spec fn total(rows: Seq<[u64; 4]>) -> int { rows.fold_left(0, adds()) }

/// The answer to a total, or a refusal.
pub open spec fn judged(sum: int) -> Option<int> { if fits(sum) { Some(sum) } else { None } }

/// DECIMAL-TOTAL-1: any order of the same rows has one outcome.
pub proof fn the_order_is_free(rows: Seq<[u64; 4]>, other: Seq<[u64; 4]>)
    requires rows.to_multiset() == other.to_multiset(),
    ensures judged(total(rows)) == judged(total(other)),
{
    lemma_fold_left_permutation(rows, other, adds(), 0);
}

/// DECIMAL-TOTAL-2: fewer than 2^64 rows never fill the state.
pub proof fn no_partial_sum_is_too_large(rows: Seq<[u64; 4]>)
    requires rows.len() < 0x1_0000_0000_0000_0000,
    ensures -place(6) <= 2 * total(rows) < place(6),
{
    within_its_rows(rows);
    let (n, one) = (rows.len() as int, place(4));
    assert(place(4) > 0 && place(4) * 0x1_0000_0000_0000_0000 < place(6)) by (compute);
    assert(n * one <= 0x1_0000_0000_0000_0000 * one) by (nonlinear_arith) requires n <= 0x1_0000_0000_0000_0000, one > 0;
}

proof fn within_its_rows(rows: Seq<[u64; 4]>)
    ensures -(rows.len() * place(4)) <= 2 * total(rows) <= rows.len() * place(4),
    decreases rows.len(),
{
    if rows.len() > 0 {
        let front = rows.drop_last();
        within_its_rows(front);
        low_is_below_its_place(rows.last()@, 4);
        assert(total(rows) == total(front) + written(rows.last()@, 4));
        assert(rows.len() * place(4) == front.len() * place(4) + place(4)) by (nonlinear_arith)
            requires rows.len() == front.len() + 1;
    } else {
        assert(rows.len() * place(4) == 0) by (nonlinear_arith) requires rows.len() == 0;
    }
}

/// DECIMAL-TOTAL-3: a state that took the rows one by one gives that outcome.
pub fn a_state_gives_the_outcome(rows: &[[u64; 4]]) -> (out: Option<[u64; 4]>)
    ensures judged(total(rows@)) == match out { Some(sum) => Some(written(sum@, 4)), None => None },
{
    let mut state = CoefficientSum::zero();
    let mut at = 0usize;
    while at < rows.len()
        invariant at <= rows@.len(), state.stands(total(rows@.take(at as int))),
        decreases rows@.len() - at,
    {
        proof {
            assert(rows@.take(at + 1).drop_last() =~= rows@.take(at as int));
            assert(rows@.take(at + 1).last() == rows@[at as int]);
        }
        state.add(rows[at]);
        at += 1;
    }
    proof {
        assert(rows@.take(at as int) =~= rows@);
        no_partial_sum_is_too_large(rows@);
    }
    let out = state.narrowed();
    proof {
        // Whatever four limbs write also fits in four limbs.
        if let Some(sum) = out { low_is_below_its_place(sum@, 4); }
    }
    out
}

}
